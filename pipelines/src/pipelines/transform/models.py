"""Normalized job posting schema shared by every connector."""

from __future__ import annotations

from datetime import UTC, datetime
from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field, HttpUrl


class JobSource(StrEnum):
    GREENHOUSE = "greenhouse"
    LEVER = "lever"
    ASHBY = "ashby"
    USAJOBS = "usajobs"
    MANUAL_URL = "manual_url"
    MANUAL_PDF = "manual_pdf"
    MANUAL_TEXT = "manual_text"  # pasted JD text (P2-4 ATS scoring)


class WorkplaceType(StrEnum):
    REMOTE = "remote"
    HYBRID = "hybrid"
    ONSITE = "onsite"
    UNKNOWN = "unknown"


class Compensation(BaseModel):
    """Pay range as the board publishes it. Amounts are left out when only a summary string exists."""

    model_config = ConfigDict(frozen=True)

    summary: str | None = None
    currency: str | None = None
    min_amount: float | None = None
    max_amount: float | None = None
    interval: str | None = None  # e.g. "1 YEAR", "per-year-salary"


class JobPosting(BaseModel):
    """A sanitized job posting.

    `description_text` is plain text: HTML is stripped, entities decoded, control
    characters removed and whitespace collapsed. It is still untrusted third-party
    text; downstream prompts must wrap it in `<untrusted_job_description>` (P1-3).
    """

    model_config = ConfigDict(frozen=True)

    source: JobSource
    source_job_id: str = Field(description="ID of the posting at its source (ATS id, URL hash or file hash).")
    board: str | None = Field(default=None, description="ATS board token / company slug, if any.")
    company: str | None = None
    title: str
    location: str | None = None
    all_locations: list[str] = Field(default_factory=list)
    country: str | None = None
    workplace_type: WorkplaceType = WorkplaceType.UNKNOWN
    employment_type: str | None = None
    department: str | None = None
    team: str | None = None
    description_text: str
    compensation: Compensation | None = None
    job_url: HttpUrl | None = None
    apply_url: HttpUrl | None = None
    published_at: datetime | None = None
    updated_at: datetime | None = None
    fetched_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
