#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
Stage 2: build full CKAN metadata for the top N repos found by stage 1.

The numbers come from the GitHub API. GitHub Copilot writes the description and picks
extension_type. Without COPILOT_GITHUB_TOKEN, or when Copilot fails, the repo's own
description and README intro are used instead, with a keyword guess at the type.

Writes new_extensions_enriched.csv incrementally and skips repos already present
in it, so an interrupted run resumes instead of fetching the same repos twice.
"""

import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import argparse
import csv
import json
import shutil
import subprocess
import tempfile
import time
from datetime import datetime

import cloudscraper
import requests
from github import Auth, Github, RateLimitExceededException

from config import CKAN_BASE_URL, SESSION_HEADERS, github_core_rate
from discovery_lib import (
    build_ai_prompt,
    build_tags,
    ckan_slug,
    clean_topics,
    describe,
    detect_ai_related,
    format_language_stats,
    guess_extension_type,
    is_template_stub,
    parse_ai_reply,
    parse_ckan_versions,
    repo_lifespan_days,
)

GITHUB_TOKEN = os.getenv("GITHUB_TOKEN", "")

INPUT_FILE = "new_extensions.csv"
OUTPUT_FILE = "new_extensions_enriched.csv"
SKIPPED_FILE = "skipped_existing.csv"

DEFAULT_LIMIT = 50
MAX_CONTRIBUTORS = 5

FIELDNAMES = [
    "name", "title", "url", "notes", "detailed_info", "extension_type", "description_source",
    "tag_string", "publisher", "organization_url", "contact_name", "contact_email",
    "ckan_version", "language_stats", "repository_size", "stars", "forks_count", "open_issues",
    "total_releases", "latest_release", "release_date", "last_update",
    "contributors_count", "contributors", "contributor_details", "discussions", "license",
    "is_archived", "archive_reason", "is_featured",
]


def ckan_session():
    session = cloudscraper.create_scraper()
    session.headers.update(SESSION_HEADERS)  # carries the Cloudflare bypass header
    api_key = os.getenv("CKAN_API_KEY")
    if api_key:
        session.headers["Authorization"] = api_key
    return session


def existing_slug_state(session, slug):
    """
    Return the CKAN state of a slug ('active', 'deleted', ...), or '' if it is free.

    Only a 404 means free. A 403 is a private or deleted package this key cannot read,
    and anything else is unknown, so both are left for the next monthly run.

    package_search omits soft-deleted packages, so stage 1's diff reports them as new
    every month. Checking here keeps the run from drafting an extension somebody
    deliberately removed from the catalog.
    """
    try:
        response = session.get(f"{CKAN_BASE_URL}/api/3/action/package_show", params={"id": slug}, timeout=30)
        if response.status_code == 404:
            return ""
        if response.status_code != 200:
            return f"unknown (HTTP {response.status_code})"
        return response.json()["result"].get("state", "active")
    except (requests.RequestException, ValueError, KeyError):
        return "unknown (lookup failed)"


def parse_limit(raw):
    """'all' or 0 means no cap — used for the first run's backlog."""
    if raw is None:
        return DEFAULT_LIMIT
    text = str(raw).strip().lower()
    if text in ("all", "0", ""):
        return None
    try:
        return int(text)
    except ValueError:
        return DEFAULT_LIMIT


def fetch_text(url, timeout=15):
    """GET a raw file, returning '' for anything that isn't a clean 200."""
    try:
        response = requests.get(url, timeout=timeout)
        return response.text if response.status_code == 200 else ""
    except requests.RequestException:
        return ""


def get_topics(repo):
    """
    Topics from the repo payload.

    PyGithub's get_topics() calls a deprecated endpoint that 422s, and the topics are
    already in the repository JSON, so this costs nothing extra.
    """
    try:
        return repo.raw_data.get("topics", []) or []
    except Exception:
        return []


def get_readme(repo):
    """
    README text and its URL on GitHub.

    The URL is the target of the 'Read the documentation' link at the end of every
    description. Repos with no README fall back to the repository page.
    """
    try:
        readme = repo.get_readme()
        return readme.decoded_content.decode("utf-8", errors="replace"), readme.html_url
    except Exception:
        return "", repo.html_url


def get_ckan_versions(repo, readme):
    """Scan ckan_ecosystem.yaml, then setup.py, then the README, for CKAN versions."""
    sources = []
    for branch in ("main", "master"):
        yaml_text = fetch_text(f"https://raw.githubusercontent.com/{repo.full_name}/{branch}/ckan_ecosystem.yaml")
        if yaml_text:
            sources.append(yaml_text)
            break

    for branch in ("main", "master"):
        setup_text = fetch_text(f"https://raw.githubusercontent.com/{repo.full_name}/{branch}/setup.py")
        if setup_text:
            sources.append(setup_text)
            break

    sources.append(readme)
    return parse_ckan_versions(*sources)


def get_contributors(repo):
    """
    Top contributors by commit count, with the public email GitHub exposes.

    Costs one extra API call per contributor, which is why it stops at MAX_CONTRIBUTORS.
    """
    details = []
    try:
        for contributor in repo.get_contributors()[:MAX_CONTRIBUTORS]:
            details.append({
                "username": contributor.login,
                "contributions": contributor.contributions,
                "profile_url": contributor.html_url,
                "email": contributor.email or "Not available",
                "name": contributor.name or contributor.login,
            })
    except Exception as e:
        print(f"    contributors unavailable: {e}")

    return details


def ask_copilot(prompt):
    """
    One Copilot CLI answer, or '' on any failure.

    The prompt carries an untrusted README, so Copilot gets no tools, an empty folder, and
    an environment without this job's other secrets. An empty --available-tools value would
    leave every tool enabled, so it names one that does not exist.
    """
    env = {key: os.environ[key] for key in ("PATH", "HOME", "COPILOT_GITHUB_TOKEN") if key in os.environ}
    with tempfile.TemporaryDirectory() as folder:
        try:
            result = subprocess.run(
                ["copilot", "-p", prompt, "--silent", "--available-tools=none", "--disable-builtin-mcps",
                 "--no-custom-instructions", "--no-ask-user", "--no-color"],
                capture_output=True, text=True, timeout=180, cwd=folder, env=env)
        except (OSError, subprocess.TimeoutExpired) as e:
            print(f"    Copilot failed: {type(e).__name__}")
            return ""
    if result.returncode != 0:
        print(f"    Copilot failed: {(result.stderr or result.stdout).strip()[:300]}")
        return ""
    return result.stdout


class Describer:
    """Copilot descriptions, falling back to the repo's own words."""

    MAX_FAILURES = 3  # in a row: a bad token or an outage, so stop asking

    def __init__(self):
        self.enabled = bool(os.getenv("COPILOT_GITHUB_TOKEN") and shutil.which("copilot"))
        self.failures = 0
        if not self.enabled:
            print("::warning::Copilot is not set up, using the repositories' own descriptions")

    def describe(self, repo, topics, readme, readme_url):
        """Returns (notes, detailed_info, extension_type, description_source)."""
        if self.enabled:
            reply = ask_copilot(build_ai_prompt(repo.name, repo.description, topics, readme))
            parsed = parse_ai_reply(reply, readme_url)
            if parsed:
                self.failures = 0
                return (*parsed, "ai_generated")

            print("    no usable Copilot answer, using the repo's own description")
            self.failures += 1
            if self.failures >= self.MAX_FAILURES:
                self.enabled = False
                print("::warning::Copilot failed repeatedly, the remaining drafts use the repositories' own descriptions")

        notes, detailed_info = describe(repo.name, repo.description, readme, readme_url)
        return notes, detailed_info, guess_extension_type(repo.name, repo.description, topics), ""


def enrich(repo, github_row, describer):
    """
    Build one CKAN-ready row from a GitHub repo.

    Returns None for an abandoned cookiecutter trial, which should not be cataloged.
    """
    readme, readme_url = get_readme(repo)
    topics = clean_topics(get_topics(repo))

    releases = repo.get_releases()
    first_page = releases.get_page(0)
    latest = first_page[0] if first_page else None
    total_releases = releases.totalCount if releases.totalCount is not None else len(first_page)

    lifespan = repo_lifespan_days(github_row.get("created_at"), github_row.get("pushed_at"))
    if is_template_stub(readme, repo.stargazers_count, total_releases, lifespan):
        return None

    contributors = get_contributors(repo)
    owner = repo.owner

    notes, detailed_info, extension_type, source = describer.describe(repo, topics, readme, readme_url)

    ckan_versions = get_ckan_versions(repo, readme)
    is_deprecated = "deprecat" in (readme or "").lower()[:2000]

    tags = build_tags(
        topics=topics,
        extension_type=extension_type,
        ckan_versions=ckan_versions,
        is_ai=detect_ai_related(readme, repo.description, " ".join(topics)),
        owner_type=getattr(owner, "type", ""),
        is_archived=repo.archived,
        is_deprecated=is_deprecated,
    )

    return {
        "name": repo.name.lower(),
        "title": repo.name,
        "url": repo.html_url,
        "notes": notes,
        "detailed_info": detailed_info,
        "extension_type": extension_type,
        "description_source": source,
        "tag_string": ", ".join(tags),
        "publisher": owner.name or owner.login,
        "organization_url": owner.blog or owner.html_url,
        "contact_name": ", ".join(c["name"] for c in contributors),
        "contact_email": ", ".join(c["email"] for c in contributors if c["email"] != "Not available"),
        "ckan_version": json.dumps(ckan_versions),
        "language_stats": format_language_stats(repo.get_languages()),
        "repository_size": repo.size,
        "stars": repo.stargazers_count,
        "forks_count": repo.forks_count,
        "open_issues": repo.open_issues_count,
        "total_releases": total_releases,
        "latest_release": latest.tag_name if latest else "",
        "release_date": latest.created_at.strftime("%Y-%m-%d") if latest else "",
        "last_update": repo.pushed_at.isoformat() if repo.pushed_at else "",
        "contributors_count": len(contributors),
        "contributors": json.dumps([c["username"] for c in contributors]),
        "contributor_details": json.dumps(contributors),
        "discussions": "TRUE" if getattr(repo, "has_discussions", False) else "FALSE",
        "license": repo.license.spdx_id if repo.license else "",
        "is_archived": "FALSE",
        "archive_reason": "Not archived",
        "is_featured": "FALSE",
    }


def load_done():
    """Repo names already enriched, so a resumed run skips them."""
    if not os.path.exists(OUTPUT_FILE):
        return set()

    with open(OUTPUT_FILE, newline="", encoding="utf-8") as f:
        return {row["name"] for row in csv.DictReader(f) if row.get("name")}


def main():
    parser = argparse.ArgumentParser(description="Enrich newly discovered CKAN extensions")
    parser.add_argument("--limit", default=os.getenv("ENRICH_LIMIT"),
                        help="How many repos to enrich, or 'all' for no cap (default 50)")
    parser.add_argument("--include-collisions", action="store_true",
                        help="Also enrich repos whose extension name is already in the catalog")
    args = parser.parse_args()
    limit = parse_limit(args.limit)

    print("CKAN Extension Discovery — Stage 2: enrich metadata")
    print("=" * 60)

    if not GITHUB_TOKEN:
        print("Error: GITHUB_TOKEN is not set.")
        return 1

    if not os.path.exists(INPUT_FILE):
        print(f"Error: {INPUT_FILE} not found. Run 1discover.py first.")
        return 1

    with open(INPUT_FILE, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))

    # A name already in the catalog usually means the repo changed owners rather than
    # being a new extension. Stage 3 refuses those anyway, so they are skipped here.
    if not args.include_collisions:
        before = len(rows)
        rows = [r for r in rows if r.get("name_collision", "FALSE") != "TRUE"]
        if before != len(rows):
            print(f"Skipping {before - len(rows)} repos whose extension name is already in the catalog")

    done = load_done()
    if done:
        rows = [r for r in rows if r["full_name"].split("/")[-1].lower() not in done]
        print(f"Resuming: {len(done)} repos already enriched")

    if not rows:
        print("Nothing to enrich.")
        return 0

    ckan = ckan_session()
    kept = []
    already_present = []

    print("Checking candidate slugs against CKAN (catches soft-deleted packages)...")
    for row in rows:
        slug = ckan_slug(row["full_name"].split("/")[-1])
        state = existing_slug_state(ckan, slug)
        if state:
            already_present.append({"name": slug, "url": row.get("url", ""), "ckan_state": state})
        else:
            kept.append(row)
        time.sleep(0.5)

    if already_present:
        with open(SKIPPED_FILE, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=["name", "url", "ckan_state"])
            writer.writeheader()
            writer.writerows(already_present)

        states = {}
        for item in already_present:
            states[item["ckan_state"]] = states.get(item["ckan_state"], 0) + 1
        print(f"  {len(already_present)} already exist in CKAN ({states}) — logged to {SKIPPED_FILE}")

    rows = kept
    if not rows:
        print("Every candidate already exists in CKAN. Nothing to enrich.")
        return 0

    # The limit counts repos actually enriched. Slicing the list instead would let
    # template stubs, which are never drafted and so return every month, use up the
    # quota and starve new repos that sort below them.
    print(f"\n{len(rows)} candidates | limit: {limit or 'none'}\n")

    describer = Describer()
    github = Github(auth=Auth.Token(GITHUB_TOKEN))
    write_header = not os.path.exists(OUTPUT_FILE)
    processed = 0
    failed = 0
    stubs = 0

    with open(OUTPUT_FILE, "a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDNAMES)
        if write_header:
            writer.writeheader()

        for index, row in enumerate(rows, 1):
            if limit is not None and processed >= limit:
                print(f"Limit of {limit} reached, the rest wait for the next run")
                break

            full_name = row["full_name"]
            print(f"[{index}/{len(rows)}] {full_name}")

            try:
                repo = github.get_repo(full_name)
                record = enrich(repo, row, describer)

                if record is None:
                    stubs += 1
                    print("    skipped: abandoned template stub (no traction, short-lived, boilerplate README)")
                    continue

                writer.writerow(record)
                f.flush()  # incremental: a crash keeps everything already fetched
                processed += 1
                print(f"    {record['extension_type']} | {record['notes'][:70]}")
                print(f"    tags: {record['tag_string']}")

            except RateLimitExceededException:
                reset = github_core_rate(github).reset
                wait = (reset - datetime.now(reset.tzinfo)).total_seconds() + 60
                print(f"    GitHub rate limit hit, sleeping {wait / 60:.1f} minutes")
                time.sleep(max(wait, 60))

            except Exception as e:
                print(f"    failed: {e}")
                failed += 1

            if index % 10 == 0:
                remaining = github_core_rate(github).remaining
                print(f"  -- GitHub core budget: {remaining} remaining")
                if remaining < 200:
                    reset = github_core_rate(github).reset
                    wait = (reset - datetime.now(reset.tzinfo)).total_seconds() + 60
                    print(f"  -- budget low, sleeping {wait / 60:.1f} minutes")
                    time.sleep(max(wait, 60))

    print("\n" + "=" * 60)
    print(f"Enriched : {processed}")
    print(f"Stubs    : {stubs}  (abandoned template trials, not cataloged)")
    print(f"Failed   : {failed}")
    print(f"Output   : {OUTPUT_FILE}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
