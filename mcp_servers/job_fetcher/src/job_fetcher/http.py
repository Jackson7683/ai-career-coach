"""Shared HTTP client settings."""

from __future__ import annotations

import httpx

USER_AGENT = "ai-career-coach-job-fetcher/0.1 (+public ATS posting APIs)"
DEFAULT_TIMEOUT = httpx.Timeout(20.0, connect=10.0)


def make_client(transport: httpx.BaseTransport | None = None) -> httpx.Client:
    return httpx.Client(
        headers={"User-Agent": USER_AGENT, "Accept": "application/json"},
        timeout=DEFAULT_TIMEOUT,
        follow_redirects=True,
        transport=transport,
    )
