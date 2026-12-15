"""Turn a pasted job or board URL into an ATS board reference.

Accepts board pages and job pages on the hosted Greenhouse / Lever / Ashby
domains, e.g. `https://job-boards.greenhouse.io/stripe/jobs/123`,
`https://jobs.lever.co/palantir`, `https://jobs.ashbyhq.com/linear/abc`.
Anything else returns None: the registry only holds boards whose public API we
can call.
"""

from __future__ import annotations

import re
from urllib.parse import parse_qs, urlparse

from pipelines.registry.models import BoardRef

_TOKEN_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$")
# EU-hosted boards (job-boards.eu.greenhouse.io, jobs.eu.lever.co) use other API hosts: not supported yet.
_GREENHOUSE_HOSTS = {"boards.greenhouse.io", "job-boards.greenhouse.io"}
_RESERVED = {"embed", "jobs", "api", "v1"}


def parse_board_url(url: str) -> BoardRef | None:
    parsed = urlparse(url.strip())
    if parsed.scheme not in {"http", "https"}:
        return None
    host = (parsed.hostname or "").lower()
    parts = [p for p in parsed.path.split("/") if p]
    query = parse_qs(parsed.query)
    token: str | None = None
    provider: str | None = None
    if host in _GREENHOUSE_HOSTS:
        provider = "greenhouse"
        if parts[:1] == ["embed"]:
            token = (query.get("for") or [None])[0]
        elif parts:
            token = parts[0]
    elif host == "boards-api.greenhouse.io" and parts[:2] == ["v1", "boards"] and len(parts) >= 3:
        provider, token = "greenhouse", parts[2]
    elif host == "jobs.lever.co" and parts:
        provider, token = "lever", parts[0]
    elif host == "jobs.ashbyhq.com" and parts:
        provider, token = "ashby", parts[0]
    if not provider or not token or token.lower() in _RESERVED or not _TOKEN_RE.fullmatch(token):
        return None
    return BoardRef(provider, token.lower())
