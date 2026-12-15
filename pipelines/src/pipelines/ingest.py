"""Ingestion steps behind `ats_ingestion_dag`, kept out of the DAG file so they are testable.

1. `fetch_raw_board` + `land_raw`: one API call per board, response stored
   unchanged in S3 (`raw/...`). With `samples_dir`, the committed sample
   responses in `mcp_servers/job_fetcher/samples/raw` stand in for the live
   APIs (offline development, CI, sandboxes without ATS network access).
2. `stage_new_postings`: normalize every landed response into `JobPosting`s,
   dedup against Postgres, run the P1-3 guards on new postings only, and land
   them as one `postings/...jsonl` file for `warehouse_sync_dag`.

`job_fetcher` is imported lazily: it depends on `pipelines`, so `pipelines`
can't declare it. `uv sync --all-packages` installs both, and the Airflow
container puts both `src/` folders on `PYTHONPATH`.
"""

from __future__ import annotations

import json
import logging
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from pipelines import lake
from pipelines.lake import S3Client, StagedPosting
from pipelines.transform.guard import guard_posting
from pipelines.transform.models import JobPosting

if TYPE_CHECKING:
    from pipelines.transform.pii import PiiMasker

log = logging.getLogger(__name__)

# Boards ingested when no Airflow Variable overrides them. Same boards as the
# P1-2 samples, so `use_samples` runs cover all of them.
DEFAULT_BOARDS: list[dict[str, str]] = [
    {"provider": "greenhouse", "board": "stripe"},
    {"provider": "lever", "board": "palantir"},
    {"provider": "ashby", "board": "linear"},
]
SAMPLE_FILES = {
    ("greenhouse", "stripe"): "greenhouse_stripe_jobs_list.json",
    ("lever", "palantir"): "lever_palantir_postings_limit1.json",
    ("ashby", "linear"): "ashby_linear_job_board.json",
    ("usajobs", "vata"): "usajobs_vata_search.json",  # synthetic, see its _sample_note
}


@dataclass
class BoardFetch:
    provider: str
    board: str
    raw_key: str | None = None
    job_count: int = 0
    error: str | None = None
    status_code: int | None = None  # HTTP status of a failed fetch (404: board gone)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class StageSummary:
    postings_key: str | None
    fetched: int = 0
    new: int = 0
    duplicates: int = 0
    flagged: int = 0
    pii_masked: int = 0
    failed_boards: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _connectors() -> dict[str, Any]:
    from job_fetcher.connectors import CONNECTORS

    return CONNECTORS


def fetch_raw_board(provider: str, board: str, *, samples_dir: str | Path | None = None,
                    limit: int | None = None, client: Any = None) -> Any:
    """The board's API response as JSON (dict for Greenhouse/Ashby/USAJobs, list for Lever)."""
    connectors = _connectors()
    if provider not in connectors:
        raise ValueError(f"Unknown ATS provider {provider!r}; expected one of {sorted(connectors)}")
    if samples_dir is not None:
        name = SAMPLE_FILES.get((provider, board))
        if name is None:
            raise ValueError(f"No committed sample for {provider}/{board}; samples: {sorted(SAMPLE_FILES)}")
        return json.loads((Path(samples_dir) / "raw" / name).read_text("utf-8"))
    if provider in {"lever", "usajobs"}:
        return connectors[provider].fetch_raw(board, client, limit=limit)
    return connectors[provider].fetch_raw(board, client)


def postings_from_raw(provider: str, board: str, raw: Any, *, limit: int | None = None) -> list[JobPosting]:
    """Normalize a landed response with the same rules as the connectors' `fetch_jobs`."""
    connector = _connectors()[provider]
    if provider == "usajobs":
        jobs = connector.items_from_raw(raw)
    elif provider == "lever":
        jobs = raw if isinstance(raw, list) else []
    else:
        jobs = (raw or {}).get("jobs") or []
    if provider == "ashby":
        jobs = [j for j in jobs if j.get("isListed", True)]
    return [connector.normalize(j, board) for j in jobs[:limit]]


def land_raw(s3: S3Client, bucket: str, provider: str, board: str, raw: Any, at: datetime) -> str:
    return lake.put_json(s3, bucket, lake.raw_key(provider, board, at), raw)


def fetch_and_land(s3: S3Client, bucket: str, provider: str, board: str, at: datetime, *,
                   samples_dir: str | Path | None = None, limit: int | None = None) -> BoardFetch:
    """Fetch one board and land it. Connector errors are returned, not raised, so one
    dead board doesn't fail the run; `record_board_health` feeds them to the registry."""
    from job_fetcher.connectors import ConnectorError

    result = BoardFetch(provider, board)
    try:
        raw = fetch_raw_board(provider, board, samples_dir=samples_dir, limit=limit)
        result.job_count = len(postings_from_raw(provider, board, raw, limit=limit))
    except (ConnectorError, ValueError) as exc:
        result.error = str(exc)
        result.status_code = getattr(exc, "status_code", None)
        log.warning("Board %s/%s failed: %s", provider, board, exc)
        return result
    result.raw_key = land_raw(s3, bucket, provider, board, raw, at)
    return result


def stage_new_postings(conn: Any, s3: S3Client, bucket: str, fetches: list[BoardFetch], at: datetime, *,
                       masker: PiiMasker | None = None, limit: int | None = None) -> StageSummary:
    """Dedup, guard and land new postings. Commits the dedup batch only after the S3 write."""
    from pipelines.warehouse.dedup_store import PostgresDedupStore

    key = lake.postings_key(at)
    summary = StageSummary(postings_key=key, failed_boards=[f"{f.provider}/{f.board}" for f in fetches if f.error])
    batch: list[tuple[JobPosting, str]] = []
    for f in fetches:
        if f.error or not f.raw_key:
            continue
        raw = json.loads(lake.get_bytes(s3, bucket, f.raw_key))
        batch.extend((p, f.raw_key) for p in postings_from_raw(f.provider, f.board, raw, limit=limit))
    summary.fetched = len(batch)

    store = PostgresDedupStore(conn)
    try:
        results = store.upsert_many([p for p, _ in batch], seen_at=at, posting_s3_key=key)
        staged: list[StagedPosting] = []
        for (posting, raw_key), res in zip(batch, results, strict=True):
            if not res.is_new:
                summary.duplicates += 1
                continue
            guarded = guard_posting(posting, masker)
            staged.append(StagedPosting(
                fingerprint=guarded.fingerprint,
                posting=guarded.posting,
                first_seen_at=res.record.first_seen_at,
                raw_s3_key=raw_key,
                injection_rules=sorted({fnd.rule for fnd in guarded.injection_findings}),
                pii_masked_count=len(guarded.pii_entities),
            ))
        summary.new = len(staged)
        summary.flagged = sum(1 for s in staged if s.injection_flagged)
        summary.pii_masked = sum(s.pii_masked_count for s in staged)
        if staged:
            lake.put_staged(s3, bucket, key, staged)
        else:
            summary.postings_key = None
        conn.commit()
    except BaseException:
        conn.rollback()
        raise
    return summary


def board_probe_results(fetches: list[BoardFetch]) -> list[Any]:
    """Fetch outcomes as registry probe results: 404 counts toward auto-pause, other errors don't."""
    from pipelines.registry.models import BoardRef, ProbeResult, ProbeStatus

    out = []
    for f in fetches:
        if f.error is None:
            status = ProbeStatus.OK
        elif f.status_code == 404:
            status = ProbeStatus.NOT_FOUND
        else:
            status = ProbeStatus.ERROR
        out.append(ProbeResult(BoardRef(f.provider, f.board.lower()), status, f.job_count, error=f.error))
    return out


def load_masker() -> PiiMasker | None:
    """The Presidio masker when the `pii` extra is installed, else None (logged)."""
    import importlib.util

    if importlib.util.find_spec("presidio_analyzer") is None:
        log.warning("pipelines[pii] not installed: postings are landed without PII masking")
        return None
    from pipelines.transform.pii import PiiMasker

    return PiiMasker()


def now_utc() -> datetime:
    return datetime.now(UTC)
