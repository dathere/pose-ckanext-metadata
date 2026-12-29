#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
Self-check that a catalog sync which updates nothing exits non-zero.

The sync once did nothing for months while its workflow step showed success.
Run: python test_update_catalog.py
"""

import os
import runpy
import tempfile
from types import SimpleNamespace

os.environ.setdefault("CF_BYPASS_TOKEN", "test")
os.environ["CKAN_API_KEY"] = "test"
HERE = os.path.dirname(os.path.abspath(__file__))


def reply(status):
    return SimpleNamespace(status_code=status, text="", json=lambda: {"success": status == 200, "result": {}})


def run(status_show=200, patch=200, inputs=True):
    """Run the sync over two packages against a fake CKAN 2.12. Returns (exit code, patch calls)."""
    patches = []

    def get(url, **kwargs):
        # 2.12 answers 400 to an action it does not know, such as site_read.
        return reply(status_show if url.endswith("/status_show") else 400)

    def post(url, **kwargs):
        patches.append(kwargs["data"])
        return reply(patch)

    main = runpy.run_path(os.path.join(HERE, "3updateCatalog.py"), run_name="sync")["main"]
    main.__globals__["cloudscraper"] = SimpleNamespace(
        create_scraper=lambda: SimpleNamespace(headers={}, get=get, post=post))
    main.__globals__["time"] = SimpleNamespace(sleep=lambda seconds: None)

    before = os.getcwd()
    with tempfile.TemporaryDirectory() as folder:
        os.chdir(folder)
        try:
            if inputs:
                with open("url_list.csv", "w") as f:
                    f.write("catalog_url,github_url\n")
                    f.writelines(f"https://c/extension/{n},https://github.com/o/{n}\n" for n in "ab")
                with open("dynamic_metadata_update.csv", "w") as f:
                    f.write("url,stars,discussions,release_date\n")
                    f.writelines(f"https://github.com/o/{n},3,True,No releases\n" for n in "ab")
            return main(), len(patches)
        finally:
            os.chdir(before)


def test_rate_limit_shapes():
    from config import github_core_rate
    old = SimpleNamespace(core="budget")
    new = SimpleNamespace(resources=SimpleNamespace(core="budget"))
    for limits in (old, new):
        assert github_core_rate(SimpleNamespace(get_rate_limit=lambda: limits)) == "budget"


if __name__ == "__main__":
    import sys
    sys.path.insert(0, os.path.dirname(HERE))
    assert run() == (0, 2), "healthy sync"
    assert run(status_show=503) == (1, 0), "site down"
    assert run(patch=403) == (1, 2), "every update rejected, such as by an expired key"
    assert run(inputs=False) == (1, 0), "missing input files"
    test_rate_limit_shapes()
    print("\nall checks passed")
