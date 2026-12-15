"""Guess ATS board tokens for a company.

Boards are usually named after the company or its domain (`stripe`,
`thenewyorktimes`, `andurilindustries`). We try the directory's own slug, the
domain, and squashed / hyphenated forms of the name. Guesses that drop words
(just the first word of a long name) are `loose`: they are only accepted when
the API names the company (Greenhouse does), because a short token like
`oscar` could be anyone's.
"""

from __future__ import annotations

import re
import unicodedata
from urllib.parse import urlparse

from pipelines.warehouse.db import normalize_company

_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")
_TOKEN_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{1,99}$")
# Words that are noise in a company name ("The New York Times Company").
_STOP_WORDS = {"the", "company", "group", "holdings", "technologies", "technology", "labs", "inc", "corp", "co"}
# Hosts whose first label isn't the company (shared site builders, link pages).
_SHARED_HOSTS = {"linktr.ee", "notion.site", "github.io", "webflow.io", "carrd.co", "wixsite.com", "medium.com"}


def _ascii(text: str) -> str:
    return unicodedata.normalize("NFKD", text).encode("ascii", "ignore").decode().lower()


def domain_slug(website: str | None) -> str | None:
    if not website:
        return None
    host = urlparse(website if "//" in website else f"https://{website}").hostname or ""
    host = host.lower().removeprefix("www.")
    if not host or any(host == h or host.endswith("." + h) for h in _SHARED_HOSTS):
        return None
    label = host.split(".")[0]
    return _NON_ALNUM_RE.sub("", label) or None


def name_words(name: str) -> list[str]:
    words = _NON_ALNUM_RE.split(_ascii(normalize_company(name)))
    return [w for w in words if w]


def slug_candidates(name: str, website: str | None = None,
                    hints: list[str] | None = None) -> list[tuple[str, bool]]:
    """Ordered (token, loose) guesses, most likely first, without duplicates."""
    out: dict[str, bool] = {}

    def add(token: str | None, loose: bool = False) -> None:
        if token and _TOKEN_RE.fullmatch(token) and token not in out:
            out[token] = loose

    for h in hints or []:
        add(_NON_ALNUM_RE.sub("", _ascii(h)))
    add(domain_slug(website))
    words = name_words(name)
    core = [w for w in words if w not in _STOP_WORDS] or words
    trimmed = list(words)
    while len(trimmed) > 1 and trimmed[-1] in _STOP_WORDS:  # "... Company", "... Technologies"
        trimmed.pop()
    add("".join(trimmed))
    add("".join(words))
    add("".join(core))
    add("-".join(core))
    if len(core) > 1 and len(core[0]) >= 4:
        add(core[0], loose=True)
    return list(out.items())


def names_match(expected: str, api_name: str | None) -> bool:
    """Same company? Token overlap on normalized names (suffixes like Inc ignored)."""
    if not api_name:
        return False
    a = {w for w in name_words(expected) if w not in _STOP_WORDS}
    b = {w for w in name_words(api_name) if w not in _STOP_WORDS}
    if not a or not b:
        return False
    if "".join(sorted(a)) == "".join(sorted(b)) or "".join(name_words(expected)) == "".join(name_words(api_name)):
        return True
    return a <= b or b <= a  # "Acme" ~ "Acme Rockets", but not "Acme Clinics" ~ "Acme Rockets"
