"""Greenhouse Job Board API (public, no auth).

Docs: https://developers.greenhouse.io/job-board.html
  GET https://boards-api.greenhouse.io/v1/boards/{board_token}/jobs?content=true
  GET https://boards-api.greenhouse.io/v1/boards/{board_token}/jobs/{job_id}
"""

from __future__ import annotations

from typing import Any

import httpx

from job_fetcher.connectors.base import (
    ConnectorError, check_slug, get_json, none_if_blank, parse_datetime, workplace_from,
)
from pipelines.transform.models import Compensation, JobPosting, JobSource
from pipelines.transform.sanitize import html_to_text

BASE_URL = "https://boards-api.greenhouse.io/v1/boards"


def fetch_raw(board_token: str, client: httpx.Client | None = None) -> dict[str, Any]:
    board_token = check_slug(board_token)
    return get_json(f"{BASE_URL}/{board_token}/jobs", client, params={"content": "true", "pay_transparency": "true"})


def fetch_raw_job(board_token: str, job_id: str | int, client: httpx.Client | None = None) -> dict[str, Any]:
    board_token = check_slug(board_token)
    job_id = check_slug(str(job_id), "job id")
    return get_json(f"{BASE_URL}/{board_token}/jobs/{job_id}", client, params={"pay_transparency": "true"})


def _compensation(raw: dict[str, Any]) -> Compensation | None:
    ranges = raw.get("pay_input_ranges") or []
    if not ranges:
        return None
    r = ranges[0]
    lo, hi = r.get("min_cents"), r.get("max_cents")
    return Compensation(
        summary=none_if_blank(r.get("title")),
        currency=none_if_blank(r.get("currency_type")),
        min_amount=lo / 100 if isinstance(lo, (int, float)) else None,
        max_amount=hi / 100 if isinstance(hi, (int, float)) else None,
    )


def normalize(raw: dict[str, Any], board_token: str) -> JobPosting:
    if "id" not in raw or "title" not in raw:
        raise ConnectorError("Greenhouse job is missing id/title")
    location = none_if_blank((raw.get("location") or {}).get("name"))
    offices = [o["name"] for o in raw.get("offices") or [] if o.get("name")]
    departments = [d["name"] for d in raw.get("departments") or [] if d.get("name")]
    return JobPosting(
        source=JobSource.GREENHOUSE,
        source_job_id=str(raw["id"]),
        board=board_token,
        company=none_if_blank(raw.get("company_name")) or board_token,
        title=raw["title"].strip(),
        location=location,
        all_locations=[location] if location else offices,
        workplace_type=workplace_from(None, location),
        department=departments[0] if departments else None,
        description_text=html_to_text(raw.get("content")),
        compensation=_compensation(raw),
        job_url=none_if_blank(raw.get("absolute_url")),
        apply_url=none_if_blank(raw.get("absolute_url")),
        published_at=parse_datetime(raw.get("first_published")),
        updated_at=parse_datetime(raw.get("updated_at")),
    )


def fetch_jobs(board_token: str, limit: int | None = None, client: httpx.Client | None = None) -> list[JobPosting]:
    jobs = fetch_raw(board_token, client).get("jobs") or []
    return [normalize(j, board_token) for j in jobs[:limit]]


def fetch_job(board_token: str, job_id: str | int, client: httpx.Client | None = None) -> JobPosting:
    return normalize(fetch_raw_job(board_token, job_id, client), board_token)
