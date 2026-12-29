#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""Print the discovery run as markdown, for the GitHub Actions run summary."""

import csv
import os

CATALOG_URL = "https://ecosystem.ckan.org/extension"


def read(path):
    if not os.path.exists(path):
        return []
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def main():
    drafts = read("created_drafts.csv")
    created = [d for d in drafts if d["status"] == "created"]
    failed = [d for d in drafts if d["status"] != "created" and not d["status"].startswith("skipped")]

    born = {r["url"]: r["created_at"][:10] for r in read("new_extensions.csv")}

    print("## CKAN Extension Discovery\n")
    print("| Stage | Count |\n| --- | --- |")
    print(f"| Uncataloged repos found | {len(read('new_extensions.csv'))} |")
    print(f"| Skipped (slug already in CKAN) | {len(read('skipped_existing.csv'))} |")
    print(f"| Enriched | {len(read('new_extensions_enriched.csv'))} |")
    print(f"| Private drafts created | {len(created)} |")
    print(f"| Failed to create | {len(failed)} |")

    if created:
        print("\n### Drafts to review\n\nPublish to list it, or delete to decline it.\n")
        for d in created:
            print(f"- [{d['name']}]({CATALOG_URL}/{d['name']}) in `{d['org']}` ([repo]({d['url']}), created {born.get(d['url'], '?')})")

    for d in failed:
        print(f"\n**Failed:** {d['name']}: {d['status']}")


if __name__ == "__main__":
    main()
