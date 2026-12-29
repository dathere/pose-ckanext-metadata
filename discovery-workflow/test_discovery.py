#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
Self-check for the discovery logic that can silently be wrong.

Run: python test_discovery.py
No framework — plain asserts, exits non-zero on the first failure.
"""

from datetime import date, datetime, timedelta, timezone

from discovery_lib import (
    build_org_index,
    build_tags,
    ckan_slug,
    describe,
    detect_ai_related,
    guess_extension_type,
    readme_intro,
    is_template_stub,
    normalize_tag,
    repo_lifespan_days,
    clean_markdown,
    clean_topics,
    normalize_public_url,
    resolve_owner_org,
    format_language_stats,
    halve_window,
    is_dead_repo,
    normalize_repo_url,
    parse_ai_reply,
    parse_ckan_versions,
    split_date_windows,
    truncate_notes,
)

NOW = datetime(2026, 8, 17, tzinfo=timezone.utc)


def test_url_normalization():
    """The same repo written five ways must produce one key, or the diff invents new repos."""
    variants = [
        "https://github.com/OKFN/ckanext-Spatial",
        "http://github.com/okfn/ckanext-spatial/",
        "https://www.github.com/okfn/ckanext-spatial",
        "https://github.com/okfn/ckanext-spatial.git",
        "See the code at https://github.com/okfn/ckanext-spatial/tree/main/ckanext",
    ]
    for url in variants:
        assert normalize_repo_url(url) == "okfn/ckanext-spatial", url

    assert normalize_repo_url("https://gitlab.com/okfn/ckanext-spatial") == ""
    assert normalize_repo_url("https://github.com/okfn") == ""
    assert normalize_repo_url("") == ""
    assert normalize_repo_url(None) == ""


def test_dead_repo_filter():
    """0 stars AND no push in 5 years. Either condition alone keeps the repo."""
    recent = (NOW - timedelta(days=200)).isoformat()
    ancient = (NOW - timedelta(days=365 * 6)).isoformat()

    assert is_dead_repo(0, ancient, now=NOW) is True, "0 stars + 6 years stale should be dropped"
    assert is_dead_repo(0, recent, now=NOW) is False, "recent push keeps it"
    assert is_dead_repo(40, ancient, now=NOW) is False, "stars keep it"
    assert is_dead_repo(0, "", now=NOW) is False, "unknown push date keeps it"

    just_inside = (NOW - timedelta(days=365 * 5 - 10)).isoformat()
    assert is_dead_repo(0, just_inside, now=NOW) is False, "inside the 5-year line stays"


def test_date_windows_tile_without_gaps():
    """Gaps mean missed repos; overlaps mean wasted search quota."""
    windows = split_date_windows(date(2010, 1, 1), date(2026, 8, 17))

    assert windows[0][0] == date(2010, 1, 1)
    assert windows[-1][1] == date(2026, 8, 17)

    for (_, prev_end), (next_start, _) in zip(windows, windows[1:]):
        assert next_start == prev_end + timedelta(days=1), f"gap or overlap at {prev_end} -> {next_start}"

    for start, end in windows:
        assert start <= end

    assert split_date_windows(date(2026, 1, 1), date(2025, 1, 1)) == []


def test_halve_window():
    halves = halve_window(date(2020, 1, 1), date(2020, 12, 31))
    assert halves is not None
    (a_start, a_end), (b_start, b_end) = halves

    assert a_start == date(2020, 1, 1)
    assert b_end == date(2020, 12, 31)
    assert b_start == a_end + timedelta(days=1), "halves must be adjacent"

    assert halve_window(date(2020, 1, 1), date(2020, 1, 1)) is None


def test_language_stats():
    stats = format_language_stats({"Python": 84213, "JavaScript": 9210})
    assert stats.startswith("Python "), stats

    percentages = [float(part.rsplit(" ", 1)[1].rstrip("%")) for part in stats.split(", ")]
    assert abs(sum(percentages) - 100.0) < 0.2, stats

    assert format_language_stats({}) == ""
    assert format_language_stats({"Python": 0}) == ""

    # PyGithub adds a 'url' string key to the payload — it must not reach the sum.
    with_url = format_language_stats({"Python": 100, "url": "https://api.github.com/..."})
    assert with_url == "Python 100.0%", with_url


TEMPLATE_README = (
    "# ckanext-thing\n\nTODO: Put a description of your extension here: What does it do? "
    "What features does it have? Consider including some screenshots or embedding a video!\n\n"
    "## Requirements\n## Installation\n## Config Settings\n## Development Installation\n" * 3
)


def test_template_stub_detection():
    """The 113 cookiecutter trials found in the first backlog run must never be cataloged."""
    # Abandoned trial: boilerplate README, no traction, all activity in one day.
    assert is_template_stub(TEMPLATE_README, stars=0, releases=0, lifespan_days=0) is True
    # Empty or near-empty README, same profile.
    assert is_template_stub("", stars=0, releases=0, lifespan_days=2) is True
    assert is_template_stub("A tiny note.", stars=0, releases=0, lifespan_days=0) is True


def test_template_stub_protects_real_extensions():
    """Each guard alone has false positives; all three must agree."""
    # ckanext-ozwillo-routes: same template text, 5.5 years of commits. Must survive.
    assert is_template_stub(TEMPLATE_README, stars=0, releases=0, lifespan_days=2026) is False
    # Any traction at all protects it.
    assert is_template_stub(TEMPLATE_README, stars=3, releases=0, lifespan_days=0) is False
    assert is_template_stub(TEMPLATE_README, stars=0, releases=2, lifespan_days=0) is False
    # A real README, even on a short-lived repo, is not a stub.
    real = "Adds spatial search to CKAN using PostGIS. " * 30
    assert is_template_stub(real, stars=0, releases=0, lifespan_days=1) is False
    # Unknown lifespan: keep it, let a human judge.
    assert is_template_stub("", stars=0, releases=0, lifespan_days=None) is False


def test_repo_lifespan():
    assert repo_lifespan_days("2020-01-01T00:00:00Z", "2020-01-15T00:00:00Z") == 14
    assert repo_lifespan_days("2020-01-01T00:00:00Z", "2026-01-01T00:00:00Z") > 2000
    assert repo_lifespan_days("", "2020-01-01T00:00:00Z") is None


def test_normalize_tag():
    assert normalize_tag("Machine Learning") == "machine-learning"
    assert normalize_tag("  OAI-PMH  ") == "oai-pmh"
    assert normalize_tag("data_quality") == "data-quality"
    assert normalize_tag("c++") == "", "1-char result is below CKAN's 2-char tag minimum"
    assert normalize_tag("a") == ""
    assert normalize_tag("") == ""


def test_build_tags_combines_every_source():
    tags = build_tags(
        topics=["spatial", "ckan", "python"],  # 'ckan' and 'python' are stopwords
        extension_type="harvester",
        ckan_versions=["2.9", "2.10"],
        is_ai=False,
        owner_type="Organization",
    )

    assert "spatial" in tags
    assert "ckan" not in tags and "python" not in tags, tags
    assert "harvester" in tags
    assert "ckan-2.9" in tags and "ckan-2.10" in tags
    assert "organization" in tags


def test_build_tags_ai_and_independent_developer():
    tags = build_tags(extension_type="api", is_ai=True, owner_type="User")
    assert "ai" in tags
    assert "independent-developer" in tags
    assert "organization" not in tags


def test_build_tags_caps_and_dedupes():
    tags = build_tags(
        topics=["spatial", "Spatial", "spatial"] + [f"topic{i}" for i in range(20)],
        extension_type="spatial",
    )
    assert len(tags) <= 15
    assert len(tags) == len(set(tags))


def test_detect_ai_related():
    assert detect_ai_related("Uses OpenAI embeddings for semantic search") is True
    assert detect_ai_related("", "", "llm") is True
    assert detect_ai_related("Configures CKAN to use a vector store") is True
    assert detect_ai_related("A RAG pipeline over dataset metadata") is True
    assert detect_ai_related("A harvester for OAI-PMH endpoints") is False
    assert detect_ai_related(None) is False


def test_ai_detection_ignores_template_boilerplate():
    """
    The cookiecutter README says 'screenshots or embedding a video', which the substring
    matcher read as 'embedding' and tagged every stub extension as AI.
    """
    template = (
        "TODO: Put a description of your extension here: What does it do? What features "
        "does it have? Consider including some screenshots or embedding a video!"
    )
    assert detect_ai_related(template) is False


def test_ai_detection_avoids_common_word_collisions():
    """Word boundaries: 'drag' is not 'rag', 'small' is not 'llm'."""
    assert detect_ai_related("Supports drag and drop uploads") is False
    assert detect_ai_related("Ideal for small portals") is False
    assert detect_ai_related("Adds a data transformer step") is False


def test_guess_extension_type():
    assert guess_extension_type("ckanext-oai-harvester") == "harvester"
    assert guess_extension_type("ckanext-twdh_theme") == "theme"
    assert guess_extension_type("ckanext-foo", "Adds SAML login") == "authentication"
    assert guess_extension_type("ckanext-s3filestore", "Validates nothing") == "storage", "name first"
    assert guess_extension_type("ckanext-foo", None, None) == "general"
    # 'author' is not 'auth'
    assert guess_extension_type("ckanext-foo", "Lists the authors") == "general"


def test_readme_intro():
    prose = "Lets portal staff approve datasets before they are published."
    markdown = f"[![Tests](https://x/b.svg)](https://x)\n\n# ckanext-x\n\n{prose}\n\n## Requirements\n\nCKAN 2.10"
    rst = f"=========\nckanext-x\n=========\n\n.. image:: https://x/b.svg\n    :target: https://x\n\n{prose}\n\nInstallation\n------------\n"
    glued = f"# ckanext-x\n{prose}"
    for readme in (markdown, rst, glued):
        assert readme_intro(readme) == prose, readme
    assert readme_intro("# ckanext-x\n\n## Installation\n\nActivate your virtual environment and then run pip.") == ""
    assert readme_intro("**TODO:** Put a description of your extension here: What does it do?") == ""
    assert readme_intro(None) == ""


def test_describe_always_fills_notes():
    notes, info = describe("ckanext-x", None, "", "https://github.com/o/x")
    assert notes and info == "[Read the documentation](https://github.com/o/x)"
    notes, info = describe("ckanext-x", "Short.", "# x\n\nA longer paragraph about what the extension does.")
    assert notes == "Short." and info.startswith("A longer paragraph")


def test_only_h3_headings_survive():
    text = "# One\n\ntext\n\n## Two\n- a # b\n\nThree\n-----\n\n#### Four ##\n### Five"
    assert clean_markdown(text) == "### One\n\ntext\n\n### Two\n- a # b\n\n### Three\n\n### Four\n### Five"
    assert clean_markdown("See [the site](https://evil.example) <b>now</b> ![x](y)") == "See the site now"
    assert clean_markdown("Open `/page/<id>`") == "Open `/page/<id>`"


def test_parse_ai_reply():
    good = '{"notes": "Adds x.", "detailed_info": "Adds x.\\n\\n## Key features\\n- y", "extension_type": "api"}'
    notes, info, kind = parse_ai_reply(f"```json\n{good}\n```", "https://github.com/o/x")
    assert (notes, kind) == ("Adds x.", "api")
    assert "\n### Key features\n" in info and info.endswith("(https://github.com/o/x)")
    for bad in ("", "Sorry, no.", "{broken", good.replace('"api"', '"plugin"'), good.replace("Adds x.", "")
                .replace("\\n\\n## Key features\\n- y", "")):
        assert parse_ai_reply(bad) is None, bad


def test_ckan_slug():
    """Repo names carry characters CKAN rejects; 18 creates failed on this."""
    assert ckan_slug("ckanext-ytp-request-for-ckan2.8.x") == "ckanext-ytp-request-for-ckan2-8-x"
    assert ckan_slug("https-github.com-user-ckanext-thing") == "https-github-com-user-ckanext-thing"
    assert ckan_slug("ckanext-Spatial") == "ckanext-spatial"
    assert ckan_slug("ckanext-foo_bar") == "ckanext-foo_bar"
    assert ckan_slug("--ckanext--foo--") == "ckanext-foo"
    assert ckan_slug("") == ""
    assert ckan_slug("...") == ""


def test_normalize_public_url():
    """GitHub's owner 'blog' field is free text; bare domains fail CKAN's validator."""
    assert normalize_public_url("mapaction.org") == "https://mapaction.org"
    assert normalize_public_url("www.quatral.com") == "https://www.quatral.com"
    assert normalize_public_url("gabipana7.github.io") == "https://gabipana7.github.io"
    assert normalize_public_url("data.buenosaires.gob.ar/x") == "https://data.buenosaires.gob.ar/x"

    # Already valid, left alone.
    assert normalize_public_url("https://datos.gob.ar") == "https://datos.gob.ar"
    assert normalize_public_url("http://example.com") == "http://example.com"

    # Not URL-shaped: dropped rather than sinking the whole package_create.
    assert normalize_public_url("@somehandle") == ""
    assert normalize_public_url("not a url") == ""
    assert normalize_public_url("") == ""
    assert normalize_public_url(None) == ""


def test_org_resolution():
    """Catalog history wins, then name matching, then the unclassified fallback."""
    org_index = build_org_index([
        {"name": "datopian", "title": "Datopian"},
        {"name": "link-digital", "title": "Link Digital"},
        {"name": "queensland-government", "title": "Queensland Government"},
        {"name": "keitaro", "title": "Keitaro"},
    ])

    # What existing packages already do — the only thing that gets these right.
    learned = {"datashades": "link-digital", "keitaroinc": "keitaro", "qldgovau": "queensland-government"}

    assert resolve_owner_org("DataShades", "Data Shades", learned, org_index) == "link-digital"
    assert resolve_owner_org("keitaroinc", "Keitaro Inc", learned, org_index) == "keitaro"
    assert resolve_owner_org("qld-gov-au", "", learned, org_index) == "queensland-government"

    # Login matches an organization slug directly.
    assert resolve_owner_org("datopian", "Datopian", {}, org_index) == "datopian"

    # Display name matches an organization title.
    assert resolve_owner_org("some-gh-org", "Link Digital", {}, org_index) == "link-digital"

    # Nothing matches: stays unclassified for a human to assign.
    assert resolve_owner_org("randomuser", "Random Person", {}, org_index) == "unclassified"
    assert resolve_owner_org("", "", {}, org_index) == "unclassified"


def test_org_index_prefers_slug_over_title():
    index = build_org_index([{"name": "okfn", "title": "Open Knowledge Foundation"}])
    assert index["okfn"] == "okfn"
    assert index["openknowledgefoundation"] == "okfn"


def test_truncate_notes():
    long_text = "word " * 100
    assert len(truncate_notes(long_text)) <= 161  # 160 + ellipsis
    assert truncate_notes("short") == "short"
    assert truncate_notes("") == ""


def test_ckan_version_parsing():
    versions = parse_ckan_versions("Requires CKAN 2.9 or 2.10", "ckan>=2.11")
    assert versions == ["2.9", "2.10", "2.11"], versions
    assert parse_ckan_versions("no versions here") == []
    assert parse_ckan_versions(None, "") == []


def test_clean_topics():
    assert clean_topics(["ckan", "harvester", "Python", "dcat"]) == ["harvester", "dcat"]
    assert clean_topics([]) == []
    assert clean_topics(None) == []


def main():
    tests = [value for name, value in sorted(globals().items()) if name.startswith("test_")]

    for test in tests:
        test()
        print(f"  ok  {test.__name__}")

    print(f"\n{len(tests)} checks passed")


if __name__ == "__main__":
    main()
