#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
Shared configuration for CKAN metadata pipelines.
"""


import os

# Cloudflare WAF bypass token (injected via env, never hardcode)
CF_BYPASS_TOKEN = os.environ.get("CF_BYPASS_TOKEN")
if not CF_BYPASS_TOKEN:
    raise RuntimeError("CF_BYPASS_TOKEN env var is not set")

# User agent for all HTTP requests
USER_AGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/124.0.0.0 Safari/537.36"
)

# CKAN base URL
CKAN_BASE_URL = 'https://ecosystem.ckan.org'

# Common headers for all requests to ecosystem.ckan.org (WAF bypass + browser-like)
SESSION_HEADERS = {
    "User-Agent": USER_AGENT,
    "Accept": "application/json, text/plain, */*",
    "x-cf-bypass": CF_BYPASS_TOKEN,
}


def github_core_rate(github):
    """
    Return the core rate-limit record across PyGithub versions.

    Newer PyGithub 2.x moved it from `.core` to `.resources.core`, and
    requirements.txt allows any 2.x.
    """
    limits = github.get_rate_limit()
    core = getattr(limits, "core", None)
    return core if core is not None else limits.resources.core
