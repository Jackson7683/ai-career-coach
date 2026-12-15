"""One discovery run, as `company_discovery_dag.py` calls it (also usable from a script)."""

from __future__ import annotations

import logging
from dataclasses import asdict, dataclass, field
from datetime import datetime
from typing import Any

from pipelines.registry import store
from pipelines.registry.models import CompanyCandidate
from pipelines.registry.probe import Prober, discover_many

log = logging.getLogger(__name__)


@dataclass
class DiscoverySummary:
    candidates: int = 0
    probed: int = 0
    found: int = 0
    not_found: int = 0
    errors: int = 0
    boards_upserted: int = 0
    skipped_by_cap: int = 0
    by_source: dict[str, dict[str, int]] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def run_discovery(conn: Any, prober: Prober, candidates: list[CompanyCandidate], at: datetime, *,
                  max_candidates: int | None = None, workers: int = 4) -> DiscoverySummary:
    """Probe due candidates, record the outcome, and upsert boards that were found.

    Commits after every 50 candidates so a long run keeps its progress if the
    task dies; the next run skips what was already recorded.
    """
    summary = DiscoverySummary(candidates=len(candidates))
    due = store.candidates_due(conn, candidates, at)
    if max_candidates is not None and len(due) > max_candidates:
        seeds = [c for c in due if c.source == "seed"]
        rest = [c for c in due if c.source != "seed"]
        due = seeds + rest[: max(0, max_candidates - len(seeds))]
        summary.skipped_by_cap = len(seeds) + len(rest) - len(due)
    batch_size = 50
    for i in range(0, len(due), batch_size):
        outcomes = discover_many(prober, due[i:i + batch_size], workers=workers)
        store.upsert_found_boards(conn, [(c, best) for c, best, _ in outcomes if best], at)
        counts = store.record_candidates(conn, outcomes, at)
        conn.commit()
        summary.probed += len(outcomes)
        summary.found += counts["found"]
        summary.not_found += counts["not_found"]
        summary.errors += counts["error"]
        summary.boards_upserted += counts["found"]
        for c, best, err in outcomes:
            s = summary.by_source.setdefault(c.source, {"found": 0, "not_found": 0, "error": 0})
            s["found" if best else ("error" if err else "not_found")] += 1
        log.info("Discovery: %d/%d probed, %d found", summary.probed, len(due), summary.found)
    return summary


def process_submissions(conn: Any, prober: Prober, at: datetime) -> dict[str, int]:
    counts = {"accepted": 0, "rejected": 0, "pending": 0}
    for sub in store.pending_submissions(conn):
        result = prober.probe(sub.board)
        status = store.resolve_submission(conn, sub, result, at)
        if status == "accepted":
            store.upsert_found_boards(conn, [(store.submission_candidate(sub, result), result)], at)
        counts[status] += 1
    return counts


def recheck_paused(conn: Any, prober: Prober, at: datetime) -> dict[str, int]:
    """Probe paused boards again; a board that answers with jobs comes back."""
    results = [prober.probe(b) for b in store.paused_boards_due(conn, at)]
    counts = store.record_probe_results(conn, results, at)
    return {"rechecked": len(results), "reactivated": counts["ok"]}
