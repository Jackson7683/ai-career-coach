"""Postgres implementation of the P1-3 `DedupStore` protocol (`ops.posting_fingerprints`).

Portable to Redshift: no ON CONFLICT. A batch goes into a temp table, then one
UPDATE bumps the known fingerprints and one INSERT adds the new ones, under a
table lock so parallel ingestion runs can't insert the same fingerprint twice.

The store never commits. The ingestion DAG commits only after the new postings
are written to S3, so a failed S3 write rolls the batch back and the postings
are picked up again on the next run.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any

from pipelines.transform.dedup import DedupRecord, DedupResult
from pipelines.transform.fingerprint import fingerprint_posting
from pipelines.transform.models import JobPosting, JobSource
from pipelines.warehouse.db import as_utc, create_staging, insert_rows, utc_naive

TABLE = "ops.posting_fingerprints"
_COLUMNS = ("fingerprint", "source", "source_job_id", "board_token", "first_seen_at", "last_seen_at",
            "frequency_index", "posting_s3_key")


class PostgresDedupStore:
    def __init__(self, conn: Any) -> None:
        self.conn = conn

    def get(self, fingerprint: str) -> DedupRecord | None:
        with self.conn.cursor() as cur:
            cur.execute(
                f"SELECT fingerprint, source, source_job_id, first_seen_at, last_seen_at, frequency_index "
                f"FROM {TABLE} WHERE fingerprint = %s",
                (fingerprint,),
            )
            row = cur.fetchone()
        return _record(row) if row else None

    def upsert(self, posting: JobPosting, *, seen_at: datetime | None = None) -> DedupResult:
        return self.upsert_many([posting], seen_at=seen_at)[0]

    def upsert_many(self, postings: Sequence[JobPosting], *, seen_at: datetime | None = None,
                    posting_s3_key: str | None = None) -> list[DedupResult]:
        """Upsert a batch; results are in input order.

        A fingerprint that repeats inside the batch counts once per occurrence,
        and only its first occurrence is `is_new`. `posting_s3_key` is stored on
        new rows (where the caller is about to land them).
        """
        if not postings:
            return []
        seen_at = seen_at or datetime.now(UTC)
        fps = [fingerprint_posting(p) for p in postings]
        counts: dict[str, int] = {}
        first: dict[str, JobPosting] = {}
        for fp, p in zip(fps, postings, strict=True):
            counts[fp] = counts.get(fp, 0) + 1
            first.setdefault(fp, p)
        seen = utc_naive(seen_at)

        with self.conn.cursor() as cur:
            cur.execute(f"LOCK TABLE {TABLE}")
            create_staging(cur, "stg_posting_fingerprints", TABLE)
            insert_rows(cur, "stg_posting_fingerprints", _COLUMNS, [
                (fp, p.source.value, p.source_job_id, p.board, seen, seen, counts[fp], posting_s3_key)
                for fp, p in first.items()
            ])
            cur.execute(
                f"SELECT t.fingerprint FROM {TABLE} t JOIN stg_posting_fingerprints s ON t.fingerprint = s.fingerprint"
            )
            existing = {r[0] for r in cur.fetchall()}
            cur.execute(
                f"UPDATE {TABLE} SET "
                f"last_seen_at = GREATEST({TABLE}.last_seen_at, s.last_seen_at), "
                f"frequency_index = {TABLE}.frequency_index + s.frequency_index "
                f"FROM stg_posting_fingerprints s WHERE {TABLE}.fingerprint = s.fingerprint"
            )
            cur.execute(
                f"INSERT INTO {TABLE} ({', '.join(_COLUMNS)}) "
                f"SELECT {', '.join('s.' + c for c in _COLUMNS)} FROM stg_posting_fingerprints s "
                f"LEFT JOIN {TABLE} t ON t.fingerprint = s.fingerprint WHERE t.fingerprint IS NULL"
            )
            cur.execute(
                f"SELECT t.fingerprint, t.source, t.source_job_id, t.first_seen_at, t.last_seen_at, t.frequency_index "
                f"FROM {TABLE} t JOIN stg_posting_fingerprints s ON t.fingerprint = s.fingerprint"
            )
            records = {r[0]: _record(r) for r in cur.fetchall()}

        results: list[DedupResult] = []
        emitted: set[str] = set()
        for fp in fps:
            results.append(DedupResult(record=records[fp], is_new=fp not in existing and fp not in emitted))
            emitted.add(fp)
        return results


def _record(row: Sequence[Any]) -> DedupRecord:
    fp, source, job_id, first, last, freq = row
    return DedupRecord(
        fingerprint=fp, source=JobSource(source), source_job_id=job_id,
        first_seen_at=as_utc(first), last_seen_at=as_utc(last), frequency_index=freq,
    )
