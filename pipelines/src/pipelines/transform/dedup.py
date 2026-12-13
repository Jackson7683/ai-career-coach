"""Deduplicate job postings by fingerprint.

A posting seen for the first time creates a record and goes on to downstream
processing. A posting whose fingerprint is already known only updates the
tracking metadata (`last_seen_at`, `frequency_index`); nothing else changes and
no new downstream work is created.

`InMemoryDedupStore` is the reference implementation and is used in tests. The
P1-4 warehouse loader implements the same `DedupStore` protocol on Postgres,
with a unique index on `fingerprint`:

    INSERT INTO ... (fingerprint, first_seen_at, last_seen_at, frequency_index, ...)
    VALUES (%(fp)s, %(seen)s, %(seen)s, 1, ...)
    ON CONFLICT (fingerprint) DO UPDATE
       SET last_seen_at = GREATEST(t.last_seen_at, EXCLUDED.last_seen_at),
           frequency_index = t.frequency_index + 1
    RETURNING (xmax = 0) AS is_new;
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import UTC, datetime
from typing import Protocol

from pydantic import BaseModel, ConfigDict

from pipelines.transform.fingerprint import fingerprint_posting
from pipelines.transform.models import JobPosting, JobSource


class DedupRecord(BaseModel):
    model_config = ConfigDict(frozen=True)

    fingerprint: str
    source: JobSource
    source_job_id: str
    first_seen_at: datetime
    last_seen_at: datetime
    frequency_index: int = 1


class DedupResult(BaseModel):
    model_config = ConfigDict(frozen=True)

    record: DedupRecord
    is_new: bool


class DedupStore(Protocol):
    def get(self, fingerprint: str) -> DedupRecord | None: ...

    def upsert(self, posting: JobPosting, *, seen_at: datetime | None = None) -> DedupResult: ...


class InMemoryDedupStore:
    """Dict-backed store. Not thread-safe; one per DAG task or test."""

    def __init__(self) -> None:
        self._records: dict[str, DedupRecord] = {}

    def __len__(self) -> int:
        return len(self._records)

    def get(self, fingerprint: str) -> DedupRecord | None:
        return self._records.get(fingerprint)

    def upsert(self, posting: JobPosting, *, seen_at: datetime | None = None) -> DedupResult:
        seen_at = seen_at or posting.fetched_at or datetime.now(UTC)
        fp = fingerprint_posting(posting)
        existing = self._records.get(fp)
        if existing is None:
            record = DedupRecord(
                fingerprint=fp,
                source=posting.source,
                source_job_id=posting.source_job_id,
                first_seen_at=seen_at,
                last_seen_at=seen_at,
            )
            self._records[fp] = record
            return DedupResult(record=record, is_new=True)
        record = existing.model_copy(
            update={
                "last_seen_at": max(existing.last_seen_at, seen_at),
                "frequency_index": existing.frequency_index + 1,
            }
        )
        self._records[fp] = record
        return DedupResult(record=record, is_new=False)


def filter_new(postings: Iterable[JobPosting], store: DedupStore) -> list[JobPosting]:
    """Upsert every posting and return only the ones not seen before (in input order)."""
    return [p for p in postings if store.upsert(p).is_new]
