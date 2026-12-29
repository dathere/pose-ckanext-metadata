#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
Stage 1: find ckanext- repositories on GitHub that are not in the CKAN catalog.

Outputs new_extensions.csv — every uncataloged repo that survives the filters,
sorted by stars descending. Creating packages happens in stage 3; this stage only
reports.
"""

import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import csv
import time
from datetime import date, datetime, timezone

import cloudscraper
import requests

from config import CKAN_BASE_URL, SESSION_HEADERS
from discovery_lib import extract_github_url, is_dead_repo, normalize_repo_url, split_date_windows, halve_window

GITHUB_TOKEN = os.getenv("GITHUB_TOKEN", "")
GITHUB_SEARCH_URL = "https://api.github.com/search/repositories"

# Search excludes forks unless asked for them, so 'fork' needs no qualifier here.
# is:public because the token may also see private repos, which must not be listed.
SEARCH_QUERY = "ckanext- in:name is:public archived:false"

# in:name also matches 'my-ckanext-thing', so the prefix is enforced on the results.
REPO_PREFIX = "ckanext-"

# The Search API caps results at 1000 per query and allows 30 requests/minute.
SEARCH_RESULT_CAP = 1000
SEARCH_PAGE_SIZE = 100
SEARCH_SLEEP = 2.5

# CKAN's first extension predates this, so windows start here.
EARLIEST_YEAR = 2010

OUTPUT_FILE = "new_extensions.csv"

# Windows that failed every retry. Reported at the end so a partial crawl is never
# mistaken for "there were no repos that year".
FAILED_WINDOWS = []


def github_session():
    session = requests.Session()
    session.headers.update({
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
        "User-Agent": "ckan-ecosystem-discovery",
    })
    if GITHUB_TOKEN:
        session.headers["Authorization"] = f"Bearer {GITHUB_TOKEN}"
    return session


def search_page(session, query, page):
    """One Search API page, with a retry on secondary rate limiting."""
    for attempt in range(4):
        response = session.get(
            GITHUB_SEARCH_URL,
            params={"q": query, "per_page": SEARCH_PAGE_SIZE, "page": page, "sort": "stars", "order": "desc"},
        )
        time.sleep(SEARCH_SLEEP)

        if response.status_code == 200:
            return response.json()

        if response.status_code in (403, 429):
            wait = 60 * (attempt + 1)
            print(f"    rate limited (HTTP {response.status_code}), waiting {wait}s")
            time.sleep(wait)
            continue

        # GitHub search returns transient 5xx on wide queries. Retrying matters:
        # a dropped window silently loses every repo created that year.
        if response.status_code >= 500:
            wait = 10 * (attempt + 1)
            print(f"    server error (HTTP {response.status_code}), retrying in {wait}s")
            time.sleep(wait)
            continue

        print(f"    search failed: HTTP {response.status_code} — {response.text[:200]}")
        return None

    print(f"    giving up on this window after retries")
    return None


def search_window(session, start, end, depth=0):
    """
    Collect every repo created in [start, end], splitting the window if it hits the cap.

    Returns a dict keyed by 'owner/repo' so repos appearing in overlapping retries
    are de-duplicated for free.
    """
    query = f"{SEARCH_QUERY} created:{start.isoformat()}..{end.isoformat()}"
    indent = "  " * (depth + 1)

    first = search_page(session, query, 1)
    if first is None:
        FAILED_WINDOWS.append((start, end))
        return {}

    total = first.get("total_count", 0)
    print(f"{indent}{start} .. {end}: {total} repos")

    if total >= SEARCH_RESULT_CAP:
        halves = halve_window(start, end)
        if halves:
            print(f"{indent}hit the {SEARCH_RESULT_CAP} cap, splitting")
            found = {}
            for half_start, half_end in halves:
                found.update(search_window(session, half_start, half_end, depth + 1))
            return found
        print(f"{indent}cannot split further, keeping the first {SEARCH_RESULT_CAP}")

    repos = {}
    for item in first.get("items", []):
        repos[item["full_name"].lower()] = item

    pages = min((total + SEARCH_PAGE_SIZE - 1) // SEARCH_PAGE_SIZE, SEARCH_RESULT_CAP // SEARCH_PAGE_SIZE)
    for page in range(2, pages + 1):
        data = search_page(session, query, page)
        if not data:
            break
        for item in data.get("items", []):
            repos[item["full_name"].lower()] = item

    return repos


def search_all_repos(session):
    """Search every creation-date window from EARLIEST_YEAR to today."""
    print(f"Searching GitHub for: {SEARCH_QUERY}")

    windows = split_date_windows(date(EARLIEST_YEAR, 1, 1), date.today())
    repos = {}

    for start, end in windows:
        repos.update(search_window(session, start, end))

    print(f"\nGitHub total: {len(repos)} repos")
    return repos


def fetch_catalog_repos():
    """
    Every GitHub repo already in the catalog, as a set of 'owner/repo' keys.

    Scans the same fields as extensions-workflow/1getURL.py, because the GitHub URL
    is stored inconsistently across packages.
    """
    print(f"\nFetching catalog extensions from {CKAN_BASE_URL}...")

    session = cloudscraper.create_scraper()
    session.headers.update(SESSION_HEADERS)
    api_key = os.getenv("CKAN_API_KEY")
    if api_key:
        session.headers["Authorization"] = api_key

    cataloged = set()
    cataloged_names = set()
    start = 0
    rows = 1000

    while True:
        response = session.get(
            f"{CKAN_BASE_URL}/api/3/action/package_search",
            params={"fq": "type:extension", "start": start, "rows": rows, "include_private": True},
        )

        if response.status_code != 200:
            # A partial catalog would make every unread extension look new.
            raise RuntimeError(f"catalog request failed at offset {start}: HTTP {response.status_code}")

        data = response.json()
        if not data.get("success"):
            raise RuntimeError(f"catalog API returned an error at offset {start}")

        result = data["result"]
        packages = result.get("results", [])
        total = result.get("count", 0)

        for pkg in packages:
            extras = " ".join(str(e.get("value") or "") for e in pkg.get("extras", []) if isinstance(e, dict))
            resource_urls = " ".join(r.get("url") or "" for r in pkg.get("resources", []))
            repo = extract_github_url(pkg.get("url", ""), pkg.get("notes", ""), extras, resource_urls)
            if repo:
                cataloged.add(repo)
                cataloged_names.add(repo.split("/")[-1])

            # The slug is a second identity for the same extension: a repo that moved
            # owners (jqnatividad/ckanext-officedocs -> dathere/ckanext-officedocs) is a
            # new URL but an existing package.
            if pkg.get("name"):
                cataloged_names.add(pkg["name"].lower())

        start += len(packages)
        print(f"  {start}/{total} packages scanned")

        if not packages or start >= total:
            break

    print(f"Catalog total: {len(cataloged)} distinct GitHub repos, {len(cataloged_names)} known names")
    return cataloged, cataloged_names


def main():
    print("CKAN Extension Discovery — Stage 1: find uncataloged repos")
    print("=" * 60)

    if not GITHUB_TOKEN:
        print("Error: GITHUB_TOKEN is not set. Unauthenticated search is 10 req/min, too slow for this crawl.")
        return 1

    session = github_session()
    github_repos = search_all_repos(session)
    if not github_repos:
        print("No repos returned from GitHub search. Aborting.")
        return 1

    cataloged, cataloged_names = fetch_catalog_repos()
    if not cataloged:
        print("Catalog returned zero repos — refusing to treat every GitHub repo as new.")
        return 1

    now = datetime.now(timezone.utc)
    new_repos = []
    skipped_dead = 0
    skipped_prefix = 0
    name_collisions = 0

    for repo in github_repos.values():
        if not repo.get("name", "").lower().startswith(REPO_PREFIX):
            skipped_prefix += 1
            continue

        if normalize_repo_url(repo.get("html_url", "")) in cataloged:
            continue

        if is_dead_repo(repo.get("stargazers_count", 0), repo.get("pushed_at"), now=now):
            skipped_dead += 1
            continue

        repo_name = repo.get("name", "").lower()
        collision = repo_name in cataloged_names
        if collision:
            name_collisions += 1

        new_repos.append({
            "full_name": repo.get("full_name", ""),
            "url": repo.get("html_url", ""),
            "stars": repo.get("stargazers_count", 0),
            "pushed_at": repo.get("pushed_at", ""),
            "created_at": repo.get("created_at", ""),
            "name_collision": "TRUE" if collision else "FALSE",
            "description": (repo.get("description") or "").replace("\n", " ").strip(),
        })

    new_repos.sort(key=lambda r: r["stars"], reverse=True)

    with open(OUTPUT_FILE, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=["full_name", "url", "stars", "pushed_at", "created_at", "name_collision", "description"],
        )
        writer.writeheader()
        writer.writerows(new_repos)

    print("\n" + "=" * 60)
    print("DISCOVERY SUMMARY")
    print("=" * 60)
    print(f"GitHub repos found      : {len(github_repos)}")
    print(f"Already in catalog      : {len(github_repos) - len(new_repos) - skipped_dead - skipped_prefix}")
    print(f"Skipped, not {REPO_PREFIX}*  : {skipped_prefix}")
    print(f"Skipped as abandoned    : {skipped_dead}")
    print(f"New, uncataloged        : {len(new_repos)}")
    print(f"  of those, name clashes: {name_collisions} (same extension name already in the catalog)")
    print(f"Written to              : {OUTPUT_FILE}")

    if new_repos:
        print("\nTop 10 by stars:")
        for repo in new_repos[:10]:
            print(f"  {repo['stars']:>5} ★  {repo['full_name']}")

    if FAILED_WINDOWS:
        print(f"\n⚠ {len(FAILED_WINDOWS)} search window(s) failed after retries — this crawl is incomplete:")
        for start, end in FAILED_WINDOWS:
            print(f"    {start} .. {end}")
        print("  Re-run to pick up the missing repos.")

    return 0


if __name__ == "__main__":
    sys.exit(main())
