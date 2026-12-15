"""Registry tables (`ops.company_boards`, `ops.discovery_candidates`,
`ops.board_submissions`) and the `warehouse.dim_companies` mirror.

Same rules as the warehouse DDL: Redshift-compatible SQL, writes go through a
temp staging table + MERGE, keys are SHA-256 hex from Python. Nothing here
commits; the caller owns the transaction.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from pipelines.registry.models import BOARD_PROVIDERS, BoardRef, CompanyCandidate, ProbeResult, ProbeStatus
from pipelines.registry.urls import parse_board_url
from pipelines.warehouse.db import (
    company_key, create_staging, insert_rows, merge_sql, normalize_company, sha_key, utc_naive,
)

PAUSE_AFTER_404S = 3          # consecutive 404s before a board is paused
REPROBE_MISSES_AFTER = timedelta(days=28)
RECHECK_PAUSED_AFTER = timedelta(days=7)

BOARD_COLS = ("board_id", "company_key", "company_name", "ats_provider", "board_token", "industry_sector",
              "website", "discovery_source", "is_active", "consecutive_failures", "last_status", "last_error",
              "last_job_count", "discovered_at", "last_checked_at", "last_success_at", "updated_at")
CANDIDATE_COLS = ("candidate_key", "source", "company_name", "website", "industry_sector", "status", "board_id",
                  "probe_count", "first_seen_at", "last_probed_at")
DIM_COLS = ("company_key", "company_name", "normalized_name", "industry_sector", "industry_sector_source",
            "ats_provider", "board_token", "is_active", "consecutive_failures", "first_seen_at",
            "last_seen_at", "updated_at")


def _clip(value: str | None, n: int) -> str | None:
    return value[:n] if value else value


def candidate_key(cand: CompanyCandidate) -> str:
    return sha_key("candidate", cand.source, normalize_company(cand.company_name))


# --- boards ----------------------------------------------------------------------

def upsert_found_boards(conn: Any, found: Sequence[tuple[CompanyCandidate, ProbeResult]], at: datetime) -> int:
    """Add or refresh boards that a probe just confirmed (active, failures reset).

    An existing board keeps its company and discovery source; a directory
    sector fills in a missing one but never replaces it.
    """
    now = utc_naive(at)
    rows: dict[str, tuple[Any, ...]] = {}
    for cand, r in found:
        name = cand.company_name.strip()
        rows[r.board.board_id] = (
            r.board.board_id, company_key(name), _clip(name, 256), r.board.provider, _clip(r.board.token, 128),
            cand.industry_sector, _clip(cand.website, 512), cand.source, True, 0, ProbeStatus.OK.value, None,
            r.job_count, now, now, now, now,
        )
    if not rows:
        return 0
    with conn.cursor() as cur:
        create_staging(cur, "stg_company_boards", "ops.company_boards")
        insert_rows(cur, "stg_company_boards", BOARD_COLS, rows.values())
        cur.execute(merge_sql(
            "ops.company_boards", "stg_company_boards", ["board_id"], BOARD_COLS,
            update={
                "company_key": "t.company_key",
                "company_name": "t.company_name",
                "industry_sector": "COALESCE(t.industry_sector, s.industry_sector)",
                "website": "COALESCE(t.website, s.website)",
                "discovery_source": "t.discovery_source",
                "discovered_at": "t.discovered_at",
            },
        ))
    return len(rows)


def record_probe_results(conn: Any, results: Iterable[ProbeResult], at: datetime) -> dict[str, int]:
    """Apply fetch / probe outcomes to known boards (unknown boards are ignored).

    ok: failures reset, board re-activated. 404 (or an empty board): failures + 1,
    paused at `PAUSE_AFTER_404S`. error: only noted; says nothing about the board.
    """
    now = utc_naive(at)
    counts = {"ok": 0, "not_found": 0, "error": 0, "paused": 0}
    with conn.cursor() as cur:
        for r in results:
            if r.status is ProbeStatus.OK and r.job_count > 0:
                cur.execute(
                    "UPDATE ops.company_boards SET is_active = TRUE, consecutive_failures = 0, last_status = 'ok', "
                    "last_error = NULL, last_job_count = %s, last_checked_at = %s, last_success_at = %s, "
                    "updated_at = %s WHERE board_id = %s",
                    (r.job_count, now, now, now, r.board.board_id),
                )
                counts["ok"] += cur.rowcount
            elif r.status is ProbeStatus.ERROR:
                cur.execute(
                    "UPDATE ops.company_boards SET last_status = 'error', last_error = %s, last_checked_at = %s, "
                    "updated_at = %s WHERE board_id = %s",
                    (_clip(r.error, 512), now, now, r.board.board_id),
                )
                counts["error"] += cur.rowcount
            else:  # 404, or a board that answered with no jobs
                error = r.error or "board has no open jobs"
                cur.execute(
                    "UPDATE ops.company_boards SET consecutive_failures = consecutive_failures + 1, "
                    "last_status = 'not_found', last_error = %s, last_job_count = %s, last_checked_at = %s, "
                    "updated_at = %s WHERE board_id = %s",
                    (_clip(error, 512), r.job_count, now, now, r.board.board_id),
                )
                counts["not_found"] += cur.rowcount
                cur.execute(
                    "UPDATE ops.company_boards SET is_active = FALSE "
                    "WHERE board_id = %s AND is_active AND consecutive_failures >= %s",
                    (r.board.board_id, PAUSE_AFTER_404S),
                )
                counts["paused"] += cur.rowcount
    return counts


def active_boards(conn: Any) -> list[BoardRef]:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT ats_provider, board_token FROM ops.company_boards WHERE is_active "
            f"AND ats_provider IN ({', '.join(['%s'] * len(BOARD_PROVIDERS))}) ORDER BY ats_provider, board_token",
            list(BOARD_PROVIDERS),
        )
        return [BoardRef(p, t) for p, t in cur.fetchall()]


def paused_boards_due(conn: Any, at: datetime) -> list[BoardRef]:
    """Paused boards not checked for `RECHECK_PAUSED_AFTER`: the weekly run tries them again."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT ats_provider, board_token FROM ops.company_boards WHERE NOT is_active "
            "AND (last_checked_at IS NULL OR last_checked_at <= %s) ORDER BY ats_provider, board_token",
            (utc_naive(at - RECHECK_PAUSED_AFTER),),
        )
        return [BoardRef(p, t) for p, t in cur.fetchall()]


def registry_companies(conn: Any, boards: Iterable[tuple[str, str]]) -> dict[tuple[str, str], tuple[str, str, str | None]]:
    """(provider, lower(token)) -> (company_key, company_name, industry_sector) for registered boards."""
    ids = {board_id_for(p, t): (p, t.lower()) for p, t in boards}
    if not ids:
        return {}
    with conn.cursor() as cur:
        cur.execute(
            "SELECT board_id, company_key, company_name, industry_sector FROM ops.company_boards "
            f"WHERE board_id IN ({', '.join(['%s'] * len(ids))})",
            list(ids),
        )
        return {ids[b]: (k, n, s) for b, k, n, s in cur.fetchall()}


def board_id_for(provider: str, token: str) -> str:
    return BoardRef(provider, token).board_id


# --- discovery candidates -----------------------------------------------------------

def candidates_due(conn: Any, candidates: Sequence[CompanyCandidate], at: datetime) -> list[CompanyCandidate]:
    """Drop candidates already found, or missed less than `REPROBE_MISSES_AFTER` ago.

    Seed rows are always due: they are few and verify the hand-picked boards.
    """
    keyed = {candidate_key(c): c for c in candidates}
    if not keyed:
        return []
    done: set[str] = set()
    with conn.cursor() as cur:
        cur.execute(
            "SELECT candidate_key, status, last_probed_at FROM ops.discovery_candidates",
        )
        cutoff = utc_naive(at - REPROBE_MISSES_AFTER)
        for key, status, probed in cur.fetchall():
            if status == "found" or (status == "not_found" and probed > cutoff):
                done.add(key)
    return [c for k, c in keyed.items() if c.source == "seed" or k not in done]


def record_candidates(conn: Any, outcomes: Sequence[tuple[CompanyCandidate, ProbeResult | None, bool]],
                      at: datetime) -> dict[str, int]:
    now = utc_naive(at)
    rows: dict[str, tuple[Any, ...]] = {}
    counts = {"found": 0, "not_found": 0, "error": 0}
    for cand, best, err in outcomes:
        status = "found" if best else ("error" if err else "not_found")
        counts[status] += 1
        key = candidate_key(cand)
        rows[key] = (key, cand.source, _clip(cand.company_name, 256), _clip(cand.website, 512), cand.industry_sector,
                     status, best.board.board_id if best else None, 1, now, now)
    if rows:
        with conn.cursor() as cur:
            create_staging(cur, "stg_discovery_candidates", "ops.discovery_candidates")
            insert_rows(cur, "stg_discovery_candidates", CANDIDATE_COLS, rows.values())
            cur.execute(merge_sql(
                "ops.discovery_candidates", "stg_discovery_candidates", ["candidate_key"], CANDIDATE_COLS,
                update={"probe_count": "t.probe_count + 1", "first_seen_at": "t.first_seen_at"},
            ))
    return counts


# --- user-pasted URLs -----------------------------------------------------------------

@dataclass(frozen=True)
class Submission:
    submission_id: str
    url: str
    board: BoardRef
    company_name: str | None


def submit_board_url(conn: Any, url: str, at: datetime, company_name: str | None = None) -> Submission:
    """Queue a pasted job / board URL for the next discovery run.

    Raises ValueError for URLs that aren't a hosted Greenhouse / Lever / Ashby
    page. Re-submitting a board that was rejected queues it again.
    """
    board = parse_board_url(url)
    if board is None:
        raise ValueError("Not a Greenhouse, Lever or Ashby job or board URL")
    sid = board.board_id
    now = utc_naive(at)
    with conn.cursor() as cur:
        create_staging(cur, "stg_board_submissions", "ops.board_submissions")
        insert_rows(cur, "stg_board_submissions",
                    ("submission_id", "url", "ats_provider", "board_token", "company_name", "status", "submitted_at"),
                    [(sid, _clip(url.strip(), 2048), board.provider, board.token, _clip(company_name, 256),
                      "pending", now)])
        cur.execute(merge_sql(
            "ops.board_submissions", "stg_board_submissions", ["submission_id"],
            ("submission_id", "url", "ats_provider", "board_token", "company_name", "status", "note",
             "submitted_at", "processed_at"),
            update={
                "status": "CASE WHEN t.status = 'rejected' THEN 'pending' ELSE t.status END",
                "company_name": "COALESCE(s.company_name, t.company_name)",
                "note": "t.note",
                "submitted_at": "t.submitted_at",
                "processed_at": "t.processed_at",
            },
        ))
    return Submission(sid, url, board, company_name)


def pending_submissions(conn: Any) -> list[Submission]:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT submission_id, url, ats_provider, board_token, company_name FROM ops.board_submissions "
            "WHERE status = 'pending' ORDER BY submitted_at"
        )
        return [Submission(s, u, BoardRef(p, t), n) for s, u, p, t, n in cur.fetchall()]


def resolve_submission(conn: Any, sub: Submission, result: ProbeResult, at: datetime) -> str:
    """Accept a submission whose board answered with jobs; reject a 404 / empty board; keep it pending on errors."""
    if result.status is ProbeStatus.ERROR:
        return "pending"
    status = "accepted" if result.found else "rejected"
    note = None if result.found else (result.error or "board has no open jobs")[:512]
    with conn.cursor() as cur:
        cur.execute(
            "UPDATE ops.board_submissions SET status = %s, note = %s, processed_at = %s WHERE submission_id = %s",
            (status, note, utc_naive(at), sub.submission_id),
        )
    return status


def submission_candidate(sub: Submission, result: ProbeResult) -> CompanyCandidate:
    """Company name: what the user typed, else what the API says (Greenhouse), else the board token."""
    name = sub.company_name or result.api_company_name or sub.board.token
    return CompanyCandidate(source="user_url", company_name=name.strip(), boards=[sub.board])


# --- dim_companies mirror ---------------------------------------------------------------

def sync_dim_companies(conn: Any, at: datetime) -> int:
    """Mirror each registered company's primary board into `warehouse.dim_companies`.

    Primary board: active first, then most jobs, then provider/token for a stable
    tie-break. The registry owns sector (when it has one), board and health
    columns; the posting loader leaves them alone (`pipelines.warehouse.loader`).
    Returns the number of companies written.
    """
    now = utc_naive(at)
    with conn.cursor() as cur:
        cur.execute(
            "SELECT company_key, company_name, industry_sector, ats_provider, board_token, is_active, "
            "consecutive_failures, discovered_at, last_job_count FROM ops.company_boards"
        )
        boards = cur.fetchall()
    best: dict[str, tuple[Any, ...]] = {}
    any_active: dict[str, bool] = {}
    sector: dict[str, str | None] = {}
    first: dict[str, datetime] = {}
    for row in boards:
        ckey, _, sec, provider, token, active, _, discovered, jobs = row
        rank = (bool(active), jobs or 0, f"{provider}/{token}")
        if ckey not in best or rank > best[ckey][0]:
            best[ckey] = (rank, row)
        any_active[ckey] = any_active.get(ckey, False) or bool(active)
        sector[ckey] = sector.get(ckey) or sec
        first[ckey] = min(first.get(ckey, discovered), discovered)
    rows = []
    for ckey, (_, row) in best.items():
        _, name, _, provider, token, _, failures, _, _ = row
        sec = sector[ckey]
        rows.append((ckey, _clip(name, 256), _clip(normalize_company(name), 256), sec,
                     "registry" if sec else None, provider, token, any_active[ckey], failures,
                     first[ckey], first[ckey], now))
    if not rows:
        return 0
    with conn.cursor() as cur:
        create_staging(cur, "stg_registry_companies", "warehouse.dim_companies")
        insert_rows(cur, "stg_registry_companies", DIM_COLS, rows)
        cur.execute(merge_sql(
            "warehouse.dim_companies", "stg_registry_companies", ["company_key"], DIM_COLS,
            update={
                "company_name": "t.company_name",
                "normalized_name": "t.normalized_name",
                # No registry sector: keep whatever the postings inferred.
                "industry_sector": "COALESCE(s.industry_sector, t.industry_sector)",
                "industry_sector_source": "COALESCE(s.industry_sector_source, t.industry_sector_source)",
                "first_seen_at": "LEAST(t.first_seen_at, s.first_seen_at)",
                "last_seen_at": "t.last_seen_at",
            },
        ))
    return len(rows)


def sector_coverage(conn: Any) -> dict[str, int]:
    """Active boards per sector ('unknown' when the registry has none): the run's summary and AC check."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT COALESCE(industry_sector, 'unknown'), COUNT(*) FROM ops.company_boards WHERE is_active "
            "GROUP BY COALESCE(industry_sector, 'unknown') ORDER BY 1"
        )
        return {s: n for s, n in cur.fetchall()}
