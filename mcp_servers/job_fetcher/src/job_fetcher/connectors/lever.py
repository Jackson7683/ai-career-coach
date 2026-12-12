"""Lever Postings API (public, no auth).

Docs: https://github.com/lever/postings-api
  GET https://api.lever.co/v0/postings/{company}?mode=json
  GET https://api.lever.co/v0/postings/{company}/{posting_id}
EU-hosted accounts use https://api.eu.lever.co instead.
"""

from __future__ import annotations

from typing import Any

import httpx

from job_fetcher.connectors.base import (
    ConnectorError, check_slug, get_json, none_if_blank, parse_datetime, workplace_from,
)
from pipelines.transform.models import Compensation, JobPosting, JobSource
from pipelines.transform.sanitize import clean_plain_text, html_to_text

BASE_URL = "https://api.lever.co/v0/postings"
EU_BASE_URL = "https://api.eu.lever.co/v0/postings"


def _base(eu: bool) -> str:
    return EU_BASE_URL if eu else BASE_URL


def fetch_raw(company: str, client: httpx.Client | None = None, *, eu: bool = False,
              limit: int | None = None) -> list[dict[str, Any]]:
    company = check_slug(company, "company")
    params: dict[str, Any] = {"mode": "json"}
    if limit:
        params["limit"] = limit
    data = get_json(f"{_base(eu)}/{company}", client, params=params)
    if not isinstance(data, list):
        raise ConnectorError(f"Lever returned {data!r} for {company!r}")
    return data


def fetch_raw_job(company: str, posting_id: str, client: httpx.Client | None = None, *,
                  eu: bool = False) -> dict[str, Any]:
    company = check_slug(company, "company")
    posting_id = check_slug(posting_id, "posting id")
    return get_json(f"{_base(eu)}/{company}/{posting_id}", client, params={"mode": "json"})


def _description(raw: dict[str, Any]) -> str:
    parts = [clean_plain_text(raw.get("descriptionPlain")) or html_to_text(raw.get("description"))]
    for section in raw.get("lists") or []:
        heading = clean_plain_text(section.get("text"))
        body = html_to_text(section.get("content"))
        parts.append(f"{heading}\n{body}".strip())
    parts.append(clean_plain_text(raw.get("additionalPlain")) or html_to_text(raw.get("additional")))
    return "\n\n".join(p for p in parts if p)


def _compensation(raw: dict[str, Any]) -> Compensation | None:
    rng = raw.get("salaryRange") or {}
    summary = none_if_blank(raw.get("salaryDescriptionPlain"))
    if not rng and not summary:
        return None
    return Compensation(
        summary=summary,
        currency=none_if_blank(rng.get("currency")),
        min_amount=rng.get("min"),
        max_amount=rng.get("max"),
        interval=none_if_blank(rng.get("interval")),
    )


def normalize(raw: dict[str, Any], company: str) -> JobPosting:
    if "id" not in raw or "text" not in raw:
        raise ConnectorError("Lever posting is missing id/text")
    cats = raw.get("categories") or {}
    location = none_if_blank(cats.get("location"))
    return JobPosting(
        source=JobSource.LEVER,
        source_job_id=str(raw["id"]),
        board=company,
        company=company,
        title=raw["text"].strip(),
        location=location,
        all_locations=[loc for loc in cats.get("allLocations") or ([location] if location else []) if loc],
        country=none_if_blank(raw.get("country")),
        workplace_type=workplace_from(raw.get("workplaceType"), location),
        employment_type=none_if_blank(cats.get("commitment")),
        department=none_if_blank(cats.get("department")),
        team=none_if_blank(cats.get("team")),
        description_text=_description(raw),
        compensation=_compensation(raw),
        job_url=none_if_blank(raw.get("hostedUrl")),
        apply_url=none_if_blank(raw.get("applyUrl")),
        published_at=parse_datetime(raw.get("createdAt")),
    )


def fetch_jobs(company: str, limit: int | None = None, client: httpx.Client | None = None, *,
               eu: bool = False) -> list[JobPosting]:
    return [normalize(j, company) for j in fetch_raw(company, client, eu=eu, limit=limit)[:limit]]


def fetch_job(company: str, posting_id: str, client: httpx.Client | None = None, *,
              eu: bool = False) -> JobPosting:
    return normalize(fetch_raw_job(company, posting_id, client, eu=eu), company)
