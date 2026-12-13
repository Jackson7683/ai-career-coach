"""Pydantic schemas and sanitizers shared by ingestion (MCP servers, Airflow DAGs).

PII masking lives in `pipelines.transform.pii` and is not imported here, because
it needs the optional `pii` extra (Presidio + spaCy).
"""

from pipelines.transform.dedup import DedupRecord, DedupResult, DedupStore, InMemoryDedupStore, filter_new
from pipelines.transform.fingerprint import fingerprint_parts, fingerprint_posting
from pipelines.transform.guard import GuardedPosting, guard_posting
from pipelines.transform.injection import (
    UNTRUSTED_JD_SYSTEM_PROMPT,
    Finding,
    ScrubResult,
    frame_untrusted_jd,
    scrub_injection,
)
from pipelines.transform.models import Compensation, JobPosting, JobSource, WorkplaceType
from pipelines.transform.sanitize import clean_plain_text, html_to_text

__all__ = [
    "UNTRUSTED_JD_SYSTEM_PROMPT",
    "Compensation",
    "DedupRecord",
    "DedupResult",
    "DedupStore",
    "Finding",
    "GuardedPosting",
    "InMemoryDedupStore",
    "JobPosting",
    "JobSource",
    "ScrubResult",
    "WorkplaceType",
    "clean_plain_text",
    "filter_new",
    "fingerprint_parts",
    "fingerprint_posting",
    "frame_untrusted_jd",
    "guard_posting",
    "html_to_text",
    "scrub_injection",
]
