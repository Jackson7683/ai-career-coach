"""S3 raw lakehouse layout and the record format passed between the two DAGs.

Bucket layout (`S3_RAW_BUCKET`, LocalStack locally):

    raw/{provider}/{board}/dt=YYYY-MM-DD/{run_ts}.json
        The API response exactly as received. Immutable; replay and audit source.
    postings/dt=YYYY-MM-DD/{run_ts}.jsonl
        One `StagedPosting` per line: new (never seen) postings after dedup,
        injection scrubbing and PII masking. `warehouse_sync_dag` loads these.

`S3Client` is the subset of a boto3 S3 client this module uses, so tests can
pass a fake and the DAGs pass `S3Hook(...).get_conn()`.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Iterator
from datetime import UTC, datetime
from typing import Any, Protocol

from pydantic import BaseModel, ConfigDict, Field

from pipelines.transform.models import JobPosting

RAW_PREFIX = "raw"
POSTINGS_PREFIX = "postings"
_SAFE_RE = re.compile(r"[^A-Za-z0-9._-]+")


class S3Client(Protocol):
    def put_object(self, *, Bucket: str, Key: str, Body: bytes, **kwargs: Any) -> Any: ...

    def get_object(self, *, Bucket: str, Key: str, **kwargs: Any) -> Any: ...

    def list_objects_v2(self, *, Bucket: str, Prefix: str, **kwargs: Any) -> Any: ...


class StagedPosting(BaseModel):
    """A posting that passed dedup and the P1-3 guards, ready for the warehouse."""

    model_config = ConfigDict(frozen=True)

    fingerprint: str
    posting: JobPosting
    first_seen_at: datetime
    raw_s3_key: str | None = None
    injection_rules: list[str] = Field(default_factory=list)
    pii_masked_count: int = 0

    @property
    def injection_flagged(self) -> bool:
        return bool(self.injection_rules)


def _safe(part: str) -> str:
    return _SAFE_RE.sub("_", part).strip("_") or "_"


def _stamp(at: datetime) -> str:
    return at.astimezone(UTC).strftime("%Y%m%dT%H%M%S%fZ")


def raw_key(provider: str, board: str, at: datetime) -> str:
    return f"{RAW_PREFIX}/{_safe(provider)}/{_safe(board)}/dt={at.astimezone(UTC):%Y-%m-%d}/{_stamp(at)}.json"


def postings_key(at: datetime) -> str:
    return f"{POSTINGS_PREFIX}/dt={at.astimezone(UTC):%Y-%m-%d}/{_stamp(at)}.jsonl"


def put_json(s3: S3Client, bucket: str, key: str, payload: Any) -> str:
    body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    s3.put_object(Bucket=bucket, Key=key, Body=body, ContentType="application/json")
    return key


def put_staged(s3: S3Client, bucket: str, key: str, records: Iterable[StagedPosting]) -> int:
    lines = [r.model_dump_json() for r in records]
    body = ("\n".join(lines) + "\n" if lines else "").encode("utf-8")
    s3.put_object(Bucket=bucket, Key=key, Body=body, ContentType="application/x-ndjson")
    return len(lines)


def get_bytes(s3: S3Client, bucket: str, key: str) -> bytes:
    return s3.get_object(Bucket=bucket, Key=key)["Body"].read()


def read_staged(s3: S3Client, bucket: str, key: str) -> list[StagedPosting]:
    text = get_bytes(s3, bucket, key).decode("utf-8")
    return [StagedPosting.model_validate_json(line) for line in text.splitlines() if line.strip()]


def list_keys(s3: S3Client, bucket: str, prefix: str) -> Iterator[str]:
    token: str | None = None
    while True:
        kwargs: dict[str, Any] = {"Bucket": bucket, "Prefix": prefix}
        if token:
            kwargs["ContinuationToken"] = token
        page = s3.list_objects_v2(**kwargs)
        for obj in page.get("Contents") or []:
            yield obj["Key"]
        if not page.get("IsTruncated"):
            return
        token = page.get("NextContinuationToken")
