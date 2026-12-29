# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

Data pipeline workflows for cataloging metadata from CKAN instances and extensions worldwide. Powers the [CKAN Ecosystem Catalog](https://ecosystem.ckan.org/) with automated weekly updates.

## Architecture

Four independent pipelines:

### Extensions Pipeline (`extensions-workflow/`)
Collects GitHub metrics for CKAN extensions:
1. `1getURL.py` - Query CKAN catalog for extension repos, extract GitHub URLs -> `url_list.csv`
2. `2refresh.py` - Fetch GitHub metrics (stars, forks, releases, contributors, issues) -> `dynamic_metadata_update.csv`
3. `3updateCatalog.py` - Update CKAN package metadata via `package_patch` API
4. `datapump.py` - Append snapshots to datastore for time-series analysis

### Sites Pipeline (`sites-workflow/`)
Collects statistics from live CKAN instances:
1. `1getSitesURL.py` - Extract CKAN instance URLs from catalog -> `site_urls.csv`
2. `2CKANActionAPI.py` - Query CKAN Action API (`status_show`, `package_list`, etc.) with 10 concurrent workers -> `ckan_stats.csv`
3. `3updateSitesCatalog.py` - Update CKAN site metadata
4. `datapump.py` - Append snapshots to datastore

### YAML Metadata Pipeline (`yaml-workflow/`)
Fetches `ckan_ecosystem.yaml` from extension repositories and updates catalog metadata:
1. `update_from_yaml.py` - Interactive/CI script that:
   - Accepts extension names, catalog URLs, or `all` to process every extension
   - Fetches extension details from CKAN catalog to find the GitHub URL
   - Downloads and parses `ckan_ecosystem.yaml` from the repo (tries `main` then `master` branch)
   - Maps YAML fields (title, notes, tags, ckan_version, publisher, license, etc.) to CKAN package fields
   - Updates the catalog via `package_patch` API
   - Supports non-interactive mode via stdin for CI (reads piped input, auto-confirms)

### Discovery Pipeline (`discovery-workflow/`)
Finds `ckanext-*` repos on GitHub that are not in the catalog and creates them as private drafts:
1. `1discover.py` - GitHub search split by creation date, diffed against catalog GitHub URLs, minus abandoned repos -> `new_extensions.csv`
2. `2enrich.py` - metadata from GitHub, description and `extension_type` from Copilot CLI, or from the repo's own text and keywords if Copilot is unavailable. `###` is the only heading level the catalog renders -> `new_extensions_enriched.csv`
3. `3createDrafts.py` - `package_create` with `private: true` in the organization the GitHub owner already uses, else `unclassified`
4. `discovery_lib.py` - shared pure logic, covered by `test_discovery.py` (run it directly)

Publish a draft to list it. Delete it to decline it: `package_show` still finds a deleted package, so the repo is not drafted again. Purging it from the trash forgets that.

### Data Flow
Extensions and Sites pipelines follow: Discovery -> API Collection -> Catalog Sync -> Datastore Append

YAML pipeline follows: Extension Lookup -> GitHub YAML Fetch -> Field Mapping -> Catalog Sync

All scripts target `https://ecosystem.ckan.org` as the CKAN base URL.

## Running Locally

```bash
# Extensions pipeline
pip install -r requirements.txt
cd extensions-workflow
python 1getURL.py
GITHUB_TOKEN=your-token python 2refresh.py
CKAN_API_KEY=your-key python 3updateCatalog.py
CKAN_API_KEY=your-key python datapump.py

# YAML metadata pipeline
pip install -r requirements.txt
cd yaml-workflow
CKAN_API_KEY=your-key python update_from_yaml.py            # interactive mode
echo "ckanext-spatial" | CKAN_API_KEY=your-key python update_from_yaml.py  # CI mode
echo "all" | CKAN_API_KEY=your-key AUTO_CONFIRM=true python update_from_yaml.py  # all extensions

# Sites pipeline
pip install -r sites-workflow/requirements.txt
cd sites-workflow
python 1getSitesURL.py
python 2CKANActionAPI.py
CKAN_API_KEY=your-key python 3updateSitesCatalog.py
CKAN_API_KEY=your-key python datapump.py
```

## Environment Variables

- `GITHUB_TOKEN` - GitHub Personal Access Token (extensions pipeline)
- `CKAN_API_KEY` - CKAN API key with write permissions
- `COPILOT_GITHUB_TOKEN` - Fine-grained PAT with the "Copilot Requests" permission (discovery, optional)
- `ENRICH_LIMIT` - Most drafts per run, default 50, or `all`
- `AUTO_CONFIRM` - Set to `true` to skip interactive confirmation prompts (yaml pipeline)
- `CF_BYPASS_TOKEN` - Cloudflare WAF bypass token for ecosystem.ckan.org (required by `config.py`; scripts fail at import without it)

## GitHub Actions

- **Extensions**: Sundays 02:00 UTC (`.github/workflows/ckan_extension_datapump.yml`)
- **Sites**: Sundays 03:00 UTC (`.github/workflows/ckan_site_datapump.yml`)
- **Discovery**: after the Extensions run, as its last job (`.github/workflows/ckan_extension_discovery.yml`)

Secrets required: `GH_METADATA_TOKEN`, `CKAN_API_KEY`, `CF_BYPASS_TOKEN`; optional `COPILOT_GITHUB_TOKEN`

## Key Dependencies

- `pandas` - CSV/DataFrame operations
- `cloudscraper` - HTTP API calls with Cloudflare bypass
- `PyGithub` - GitHub API wrapper (extensions only)
- `PyYAML` - YAML parsing (yaml pipeline)
