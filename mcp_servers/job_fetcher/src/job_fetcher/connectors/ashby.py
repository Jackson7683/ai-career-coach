"""Ashby public Job Postings API (no auth).

Docs: https://developers.ashbyhq.com/docs/public-job-posting-api
  GET https://api.ashbyhq.com/posting-api/job-board/{board_name}?includeCompensation=true
There is no single-job endpoint; fetch the board and filter by id.
"""

from __future__ import annotations

from typing import Any

import httpx

from job_fetcher.connectors.base import (
    ConnectorError, check_slug, get_json, none_if_blank, parse_datetime, workplace_from,
)
from pipelines.transform.models import Compensation, JobPosting, JobSource
from pipelines.transform.sanitize import clean_plain_text, html_to_text

BASE_URL = "https://api.ashbyhq.com/posting-api/job-board"


def fetch_raw(board: str, client: httpx.Client | None = None) -> dict[str, Any]:
    board = check_slug(board)
    return get_json(f"{BASE_URL}/{board}", client, params={"includeCompensation": "true"})


def _compensation(raw: dict[str, Any]) -> Compensation | None:
    comp = raw.get("compensation") or {}
    summary = none_if_blank(comp.get("scrapeableCompensationSalarySummary")) or none_if_blank(
        comp.get("compensationTierSummary")
    )
    salary = next(
        (c for c in comp.get("summaryComponents") or [] if c.get("compensationType") == "Salary"),
        None,
    )
    if not summary and not salary:
        return None
    salary = salary or {}
    return Compensation(
        summary=summary,
        currency=none_if_blank(salary.get("currencyCode")),
        min_amount=salary.get("minValue"),
        max_amount=salary.get("maxValue"),
        interval=none_if_blank(salary.get("interval")),
    )


def normalize(raw: dict[str, Any], board: str) -> JobPosting:
    if "id" not in raw or "title" not in raw:
        raise ConnectorError("Ashby job is missing id/title")
    location = none_if_blank(raw.get("location"))
    secondary = [none_if_blank(s.get("location")) for s in raw.get("secondaryLocations") or []]
    postal = ((raw.get("address") or {}).get("postalAddress") or {})
    workplace = raw.get("workplaceType") or ("Remote" if raw.get("isRemote") else None)
    return JobPosting(
        source=JobSource.ASHBY,
        source_job_id=str(raw["id"]),
        board=board,
        company=board,
        title=raw["title"].strip(),
        location=location,
        all_locations=[loc for loc in [location, *secondary] if loc],
        country=none_if_blank(postal.get("addressCountry")),
        workplace_type=workplace_from(workplace, location),
        employment_type=none_if_blank(raw.get("employmentType")),
        department=none_if_blank(raw.get("department")),
        team=none_if_blank(raw.get("team")),
        description_text=clean_plain_text(raw.get("descriptionPlain")) or html_to_text(raw.get("descriptionHtml")),
        compensation=_compensation(raw),
        job_url=none_if_blank(raw.get("jobUrl")),
        apply_url=none_if_blank(raw.get("applyUrl")),
        published_at=parse_datetime(raw.get("publishedAt")),
    )


def fetch_jobs(board: str, limit: int | None = None, client: httpx.Client | None = None) -> list[JobPosting]:
    jobs = [j for j in fetch_raw(board, client).get("jobs") or [] if j.get("isListed", True)]
    return [normalize(j, board) for j in jobs[:limit]]


def fetch_job(board: str, job_id: str, client: httpx.Client | None = None) -> JobPosting:
    for j in fetch_raw(board, client).get("jobs") or []:
        if str(j.get("id")) == job_id:
            return normalize(j, board)
    raise ConnectorError(f"Ashby job {job_id!r} not found on board {board!r}")
