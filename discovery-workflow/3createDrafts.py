#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
Stage 3: create the enriched extensions as private draft packages in CKAN.

Everything lands private in the 'unclassified' organization. A human reviews each
draft in the CKAN UI, checks the description and the guessed type, reassigns the organization,
and makes it public. Nothing here publishes.
"""

import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import argparse
import csv
import json
import time

import cloudscraper

from config import CKAN_BASE_URL, SESSION_HEADERS
from discovery_lib import (
    build_org_index,
    ckan_slug,
    normalize_org_key,
    normalize_public_url,
    normalize_repo_url,
    resolve_owner_org,
)

CKAN_API_KEY = os.getenv("CKAN_API_KEY", "")
# Organization used when the GitHub owner cannot be matched to an existing one.
OWNER_ORG = os.getenv("DISCOVERY_OWNER_ORG", "unclassified")

INPUT_FILE = "new_extensions_enriched.csv"
OUTPUT_FILE = "created_drafts.csv"

REQUEST_DELAY = 1.0

# Fields copied straight from the enriched CSV to the CKAN package. topic_id is left out on
# purpose: the catalog fills it when a discussion is started.
PASSTHROUGH_FIELDS = [
    "title", "url", "notes", "detailed_info", "extension_type", "description_source",
    "publisher", "organization_url", "contact_name", "contact_email",
    "language_stats", "repository_size", "stars", "forks_count", "open_issues",
    "total_releases", "latest_release", "release_date", "last_update",
    "contributors_count", "contributor_details", "discussions", "license",
    "is_archived", "archive_reason", "is_featured",
]

# Stored as JSON lists in the CSV, sent to CKAN as real lists (multiple_text presets).
LIST_FIELDS = ["ckan_version", "contributors"]


def parse_list(value):
    if not value:
        return []
    try:
        parsed = json.loads(value)
        return parsed if isinstance(parsed, list) else []
    except (ValueError, TypeError):
        return []


def owner_login(url):
    """GitHub owner from a repo URL, or '' if it isn't a GitHub URL."""
    normalized = normalize_repo_url(url)
    return normalized.split("/")[0] if normalized else ""


URL_FIELDS = {"organization_url"}


def build_package(row, org):
    """Turn one enriched CSV row into a package_create payload."""
    package = {
        "name": ckan_slug(row["name"]),
        "type": "extension",
        "owner_org": org,
        "private": True,
    }

    for field in PASSTHROUGH_FIELDS:
        value = (row.get(field) or "").strip()

        # GitHub's owner website is free text; a bare domain fails CKAN's url_validator
        # and would sink the whole create over a cosmetic field.
        if field in URL_FIELDS:
            value = normalize_public_url(value)

        if value:
            package[field] = value

    for field in LIST_FIELDS:
        values = parse_list(row.get(field))
        if values:
            package[field] = values

    tags = [t.strip() for t in (row.get("tag_string") or "").split(",") if t.strip()]
    if tags:
        package["tags"] = [{"name": t} for t in tags]

    return package


class CKANDraftCreator:
    def __init__(self, api_key, base_url=CKAN_BASE_URL):
        self.api_base = f"{base_url}/api/3/action"
        self.session = cloudscraper.create_scraper()
        self.session.headers.update({
            **SESSION_HEADERS,
            "Authorization": api_key,
            "Content-Type": "application/json",
        })

    def exists(self, name):
        """
        True unless CKAN says 404: a 403 is a private or deleted package.

        This check is what keeps a declined draft declined. package_create itself
        accepts the name of a deleted package.

        An existing slug means the diff was wrong or a human already added it, so the
        run skips rather than patching over someone's work.
        """
        time.sleep(REQUEST_DELAY)
        response = self.session.get(f"{self.api_base}/package_show", params={"id": name})
        return response.status_code != 404

    def create(self, package):
        time.sleep(REQUEST_DELAY)
        response = self.session.post(f"{self.api_base}/package_create", data=json.dumps(package))

        if response.status_code == 200 and response.json().get("success"):
            return True, "created"

        try:
            error = response.json().get("error", {})
        except ValueError:
            error = response.text[:200]

        return False, f"HTTP {response.status_code}: {error}"

    def can_create_in(self, org):
        """
        True if the API key may create packages in org.

        organization_show would not do: it answers anonymous requests too, and CKAN
        treats an expired key as anonymous instead of rejecting it.
        """
        time.sleep(REQUEST_DELAY)
        response = self.session.get(
            f"{self.api_base}/organization_list_for_user", params={"permission": "create_dataset"}
        )
        return response.status_code == 200 and any(o["name"] == org for o in response.json()["result"])

    def org_index(self):
        """Normalized organization names and titles -> slug."""
        time.sleep(REQUEST_DELAY)
        response = self.session.get(f"{self.api_base}/organization_list", params={"all_fields": True})
        if response.status_code != 200:
            return {}
        data = response.json()
        return build_org_index(data.get("result", [])) if data.get("success") else {}

    def owner_org_map(self):
        """
        Learn GitHub owner -> CKAN organization from packages already in the catalog.

        Where an owner appears under several organizations, the most common one wins.
        """
        counts = {}
        start = 0
        rows = 1000

        while True:
            time.sleep(REQUEST_DELAY)
            response = self.session.get(
                f"{self.api_base}/package_search",
                params={"fq": "type:extension", "start": start, "rows": rows, "include_private": True},
            )
            if response.status_code != 200:
                break

            data = response.json()
            if not data.get("success"):
                break

            result = data["result"]
            packages = result.get("results", [])
            for pkg in packages:
                org = (pkg.get("organization") or {}).get("name")
                login = owner_login(pkg.get("url", ""))
                if not org or not login or org == OWNER_ORG:
                    continue
                key = normalize_org_key(login)
                counts.setdefault(key, {})
                counts[key][org] = counts[key].get(org, 0) + 1

            start += len(packages)
            if not packages or start >= result.get("count", 0):
                break

        return {owner: max(orgs.items(), key=lambda kv: kv[1])[0] for owner, orgs in counts.items()}


def main():
    parser = argparse.ArgumentParser(description="Create discovered extensions as private drafts")
    parser.add_argument("--dry-run", action="store_true", help="Print what would be created, write nothing")
    parser.add_argument("--check-key", action="store_true",
                        help="Only check that CKAN_API_KEY may create drafts, before crawling")
    args = parser.parse_args()

    if args.check_key:
        if CKANDraftCreator(CKAN_API_KEY).can_create_in(OWNER_ORG):
            print(f"CKAN_API_KEY can create packages in '{OWNER_ORG}'")
            return 0
        print(f"Error: CKAN_API_KEY is expired, invalid, or cannot create packages in '{OWNER_ORG}'.")
        return 1

    print("CKAN Extension Discovery — Stage 3: create private drafts")
    print("=" * 60)

    if not os.path.exists(INPUT_FILE):
        print(f"Error: {INPUT_FILE} not found. Run 2enrich.py first.")
        return 1

    if not CKAN_API_KEY and not args.dry_run:
        print("Error: CKAN_API_KEY is not set.")
        return 1

    with open(INPUT_FILE, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))

    if not rows:
        print("Nothing to create.")
        return 0

    print(f"Rows: {len(rows)} | fallback org: {OWNER_ORG} | private: True | dry run: {args.dry_run}\n")

    creator = CKANDraftCreator(CKAN_API_KEY or "")

    print("Learning GitHub owner -> organization mapping from the catalog...")
    owner_map = creator.owner_org_map()
    orgs = creator.org_index()
    print(f"  {len(owner_map)} owners already mapped by existing packages, {len(orgs)} organizations known\n")

    def org_for(row):
        login = owner_login(row.get("url", ""))
        return resolve_owner_org(login, row.get("publisher", ""), owner_map, orgs, default=OWNER_ORG)

    if args.dry_run:
        for row in rows:
            org = org_for(row)
            package = build_package(row, org)
            print(f"  would create {package['name']:34} org={org:28} ({package.get('extension_type')})")
        return 0

    if not creator.can_create_in(OWNER_ORG):
        print(f"Error: CKAN_API_KEY cannot create packages in '{OWNER_ORG}'.")
        return 1

    results = []
    created = skipped = failed = 0

    for index, row in enumerate(rows, 1):
        name = ckan_slug(row["name"])
        print(f"[{index}/{len(rows)}] {name or row['name']}")

        if not name:
            print("    skipped: no valid CKAN name could be derived")
            results.append({"name": row["name"], "url": row.get("url", ""), "org": "",
                            "status": "skipped: invalid name"})
            skipped += 1
            continue

        if creator.exists(name):
            print("    skipped: slug already exists")
            results.append({"name": name, "url": row.get("url", ""), "org": "", "status": "skipped: exists"})
            skipped += 1
            continue

        org = org_for(row)
        ok, message = creator.create(build_package(row, org))
        results.append({"name": name, "url": row.get("url", ""), "org": org, "status": message})

        if ok:
            print(f"    created (private) in '{org}' — {CKAN_BASE_URL}/extension/{name}")
            created += 1
        else:
            print(f"    failed: {message}")
            failed += 1

    with open(OUTPUT_FILE, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=["name", "url", "org", "status"])
        writer.writeheader()
        writer.writerows(results)

    matched = sum(1 for r in results if r["org"] and r["org"] != OWNER_ORG)

    print("\n" + "=" * 60)
    print(f"Created : {created}  ({matched} matched to an existing organization)")
    print(f"Skipped : {skipped}")
    print(f"Failed  : {failed}")
    print(f"Output  : {OUTPUT_FILE}")
    print(f"\nDrafts are private — review, then publish. Unmatched ones sit in '{OWNER_ORG}'.")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
