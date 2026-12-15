"""Helpers shared by the ATS connectors."""

from __future__ import annotations

import re
from datetime import UTC, datetime
from typing import Any

import httpx

from job_fetcher.http import make_client
from pipelines.transform.models import WorkplaceType

_SLUG_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$")


class ConnectorError(RuntimeError):
    """The ATS API returned an error or an unexpected payload.

    `status_code` is the HTTP status when the API answered with an error (404 for
    an unknown or deleted board), None for network errors and bad payloads. The
    company registry (P1-7) pauses a board only after repeated 404s.
    """

    def __init__(self, message: str, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


def check_slug(value: str, what: str = "board") -> str:
    """Board tokens go into URL paths, so only allow plain slugs."""
    value = value.strip()
    if not _SLUG_RE.fullmatch(value):
        raise ValueError(f"Invalid {what} {value!r}: use letters, digits, '.', '_' or '-'.")
    return value


def get_json(url: str, client: httpx.Client | None = None, params: dict[str, Any] | None = None,
             headers: dict[str, str] | None = None) -> Any:
    own = client is None
    client = client or make_client()
    try:
        resp = client.get(url, params=params, headers=headers)
    except httpx.HTTPError as exc:
        raise ConnectorError(f"GET {url} failed: {exc}") from exc
    finally:
        if own:
            client.close()
    if resp.status_code == 404:
        raise ConnectorError(f"Not found: {url} (check the board / company name)", 404)
    if resp.status_code >= 400:
        raise ConnectorError(f"GET {url} returned HTTP {resp.status_code}", resp.status_code)
    try:
        return resp.json()
    except ValueError as exc:
        raise ConnectorError(f"GET {url} did not return JSON") from exc


def parse_datetime(value: Any) -> datetime | None:
    """Parse ISO-8601 strings or epoch milliseconds into aware datetimes."""
    if value in (None, ""):
        return None
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(value / 1000, tz=UTC)
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=UTC)


def workplace_from(value: str | None, location_hint: str | None = None) -> WorkplaceType:
    v = (value or "").strip().lower().replace("-", "").replace("_", "").replace(" ", "")
    if v == "remote":
        return WorkplaceType.REMOTE
    if v == "hybrid":
        return WorkplaceType.HYBRID
    if v in {"onsite", "inoffice", "office"}:
        return WorkplaceType.ONSITE
    if location_hint and "remote" in location_hint.lower():
        return WorkplaceType.REMOTE
    return WorkplaceType.UNKNOWN


def none_if_blank(value: Any) -> str | None:
    if value is None:
        return None
    s = str(value).strip()
    return s or None
