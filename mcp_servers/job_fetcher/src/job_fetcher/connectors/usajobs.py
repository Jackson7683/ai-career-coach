"""USAJOBS Search API (US federal jobs; free API key).

Docs: https://developer.usajobs.gov/api-reference/get-api-search
  GET https://data.usajobs.gov/api/search?Organization={code}&ResultsPerPage=500&Page=N&Fields=Full
  Headers: User-Agent: <the email you registered>, Authorization-Key: <key>
Agency codes: GET https://data.usajobs.gov/api/codelist/agencysubelements (no key).

A "board" here is an agency subelement code (e.g. `VATA`), so federal agencies
sit in the same registry as ATS boards. Credentials come from `USAJOBS_API_KEY`
and `USAJOBS_EMAIL` (gitignored `.env`); without them every call fails with a
`ConnectorError` that has no status code, so the registry never pauses a board
for it.
"""

from __future__ import annotations

import os
from typing import Any

import httpx

from job_fetcher.connectors.base import (
    ConnectorError, check_slug, get_json, none_if_blank, parse_datetime, workplace_from,
)
from pipelines.transform.models import Compensation, JobPosting, JobSource
from pipelines.transform.sanitize import clean_plain_text, html_to_text

SEARCH_URL = "https://data.usajobs.gov/api/search"
CODELIST_URL = "https://data.usajobs.gov/api/codelist/agencysubelements"
PAGE_SIZE = 500   # API maximum
MAX_PAGES = 20    # 10k postings per agency is far above any real agency
_INTERVALS = {"PA": "per year", "PH": "per hour", "PD": "per day", "PW": "per week", "BW": "per two weeks",
              "PM": "per month"}


def credentials() -> tuple[str, str]:
    key = (os.environ.get("USAJOBS_API_KEY") or "").strip()
    email = (os.environ.get("USAJOBS_EMAIL") or "").strip()
    if not key or not email:
        raise ConnectorError("USAJobs needs USAJOBS_API_KEY and USAJOBS_EMAIL (free key: developer.usajobs.gov)")
    return key, email


def has_credentials() -> bool:
    try:
        credentials()
    except ConnectorError:
        return False
    return True


def _headers() -> dict[str, str]:
    key, email = credentials()
    return {"User-Agent": email, "Authorization-Key": key}  # per request: the client may be shared


def _search(params: dict[str, Any], client: httpx.Client | None) -> dict[str, Any]:
    return get_json(SEARCH_URL, client, params=params, headers=_headers())


def search_count(organization: str, client: httpx.Client | None = None) -> int:
    """Open postings for one agency code (one tiny request; used to probe a "board")."""
    code = check_slug(organization, "agency code").upper()
    data = _search({"Organization": code, "ResultsPerPage": 1}, client)
    result = data.get("SearchResult") or {}
    return int(result.get("SearchResultCountAll") or result.get("SearchResultCount") or 0)


def fetch_raw(organization: str, client: httpx.Client | None = None, *, limit: int | None = None) -> dict[str, Any]:
    """All open postings for an agency code, pages merged into one search-result payload."""
    code = check_slug(organization, "agency code").upper()
    items: list[dict[str, Any]] = []
    page = 1
    while page <= MAX_PAGES:
        data = _search({"Organization": code, "ResultsPerPage": PAGE_SIZE, "Page": page, "Fields": "Full"}, client)
        result = data.get("SearchResult") or {}
        batch = result.get("SearchResultItems") or []
        items.extend(batch)
        pages = int(((result.get("UserArea") or {}).get("NumberOfPages")) or 1)
        if not batch or page >= pages or (limit and len(items) >= limit):
            break
        page += 1
    return {"SearchResult": {"SearchResultCount": len(items), "SearchResultItems": items[:limit]}}


def fetch_agency_codes(client: httpx.Client | None = None) -> list[dict[str, Any]]:
    """Enabled agency subelements from the public code list (no key needed)."""
    data = get_json(CODELIST_URL, client)
    values = ((data.get("CodeList") or [{}])[0]).get("ValidValue") or []
    return [v for v in values if v.get("IsDisabled") != "Yes" and v.get("Code")]


def items_from_raw(raw: Any) -> list[dict[str, Any]]:
    return ((raw or {}).get("SearchResult") or {}).get("SearchResultItems") or []


def _compensation(d: dict[str, Any]) -> Compensation | None:
    pay = (d.get("PositionRemuneration") or [{}])[0]
    if not pay:
        return None

    def num(v: Any) -> float | None:
        try:
            return float(v)
        except (TypeError, ValueError):
            return None

    code = none_if_blank(pay.get("RateIntervalCode"))
    return Compensation(
        summary=none_if_blank(pay.get("Description")),
        currency="USD",
        min_amount=num(pay.get("MinimumRange")),
        max_amount=num(pay.get("MaximumRange")),
        interval=_INTERVALS.get(code or "", code),
    )


def _text(value: Any) -> str:
    if isinstance(value, list):
        return "\n".join(f"- {clean_plain_text(str(v))}" for v in value if v)
    return html_to_text(value) if value and "<" in str(value) else clean_plain_text(value)


def _description(d: dict[str, Any]) -> str:
    details = (d.get("UserArea") or {}).get("Details") or {}
    sections = [
        ("Summary", details.get("JobSummary")),
        ("Duties", details.get("MajorDuties")),
        ("Qualifications", d.get("QualificationSummary")),
        ("Requirements", details.get("KeyRequirements")),
        ("Conditions of employment", details.get("Requirements")),
        ("Education", details.get("Education")),
    ]
    parts = []
    for heading, value in sections:
        body = _text(value)
        if body:
            parts.append(f"{heading}\n{body}")
    return "\n\n".join(parts)


def normalize(item: dict[str, Any], organization: str) -> JobPosting:
    d = item.get("MatchedObjectDescriptor") or {}
    job_id = item.get("MatchedObjectId") or d.get("PositionID")
    if not job_id or not d.get("PositionTitle"):
        raise ConnectorError("USAJobs item is missing MatchedObjectId/PositionTitle")
    locations = [loc.get("LocationName") for loc in d.get("PositionLocation") or [] if loc.get("LocationName")]
    location = none_if_blank(d.get("PositionLocationDisplay")) or (locations[0] if locations else None)
    countries = {loc.get("CountryCode") for loc in d.get("PositionLocation") or [] if loc.get("CountryCode")}
    schedule = (d.get("PositionSchedule") or [{}])[0].get("Name")
    apply = (d.get("ApplyURI") or [None])[0]
    return JobPosting(
        source=JobSource.USAJOBS,
        source_job_id=str(job_id),
        board=organization.lower(),
        company=none_if_blank(d.get("OrganizationName")) or organization.upper(),
        title=d["PositionTitle"].strip(),
        location=location,
        all_locations=locations,
        country=countries.pop() if len(countries) == 1 else None,
        workplace_type=workplace_from(None, location),
        employment_type=none_if_blank(schedule),
        department=none_if_blank(d.get("DepartmentName")),
        team=none_if_blank(((d.get("UserArea") or {}).get("Details") or {}).get("SubAgencyName")),
        description_text=_description(d),
        compensation=_compensation(d),
        job_url=none_if_blank(d.get("PositionURI")),
        apply_url=none_if_blank(apply),
        published_at=parse_datetime(d.get("PublicationStartDate")),
    )


def fetch_jobs(organization: str, limit: int | None = None, client: httpx.Client | None = None) -> list[JobPosting]:
    return [normalize(i, organization) for i in items_from_raw(fetch_raw(organization, client, limit=limit))[:limit]]
