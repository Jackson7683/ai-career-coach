"""Write match runs into `warehouse.fact_match_runs` / `bridge_match_run_skills` (P2-5).

A match run is one scoring of one job posting for one candidate: the P2-4 scores
(`ats_scorer`) plus, per posting skill, whether the candidate covers it. The
semantic layer (`ontology/semantic_layer`) reads these tables for
`avg_match_score_by_track` and `top_missing_skills_30d`.

Nothing personal is stored: `candidate_id` is the opaque Neo4j `:Candidate` id
(refused if it looks like an email), with no names or resume text. Same input,
same row: `match_run_key` is a hash of candidate, posting and run time, and
loads go staging table + MERGE like the rest of the warehouse.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from pipelines.warehouse.db import (
    create_staging,
    insert_rows,
    merge_sql,
    sha_key,
    skill_key,
    utc_naive,
)

COVERAGE = ("covered", "transferable", "missing", "excluded")
GAP_COVERAGE = ("missing", "excluded")  # counted as a missing skill instance
UNMAPPED_TRACK = "unmapped"

RUN_COLS = ("match_run_key", "candidate_id", "career_goal_id", "posting_key", "job_track", "match_score",
            "ats_score", "required_skill_count", "missing_skill_count", "scorer_version", "run_at", "run_date",
            "loaded_at")
SKILL_COLS = ("match_run_key", "skill_key", "skill_name", "is_required", "coverage", "run_date", "loaded_at")


@dataclass(frozen=True)
class MatchSkill:
    skill_name: str  # warehouse vocabulary (dim_skills.skill_name)
    is_required: bool
    coverage: str  # covered | transferable | missing | excluded


@dataclass(frozen=True)
class MatchRun:
    candidate_id: str
    posting_key: str
    match_score: float  # 0..1, the Skill-Graph match score (or keyword coverage without a graph)
    run_at: datetime
    scorer_version: str
    ats_score: float | None = None  # 0..1 (the 0-100 ATS score / 100)
    job_track: str | None = None  # :CareerTrack name of the posting's role archetype
    career_goal_id: str | None = None
    skills: Sequence[MatchSkill] = field(default_factory=tuple)

    @property
    def key(self) -> str:
        return sha_key("match_run", self.candidate_id, self.posting_key, utc_naive(self.run_at).isoformat())

    @property
    def required_skill_count(self) -> int:
        return sum(s.is_required for s in self.skills)

    @property
    def missing_skill_count(self) -> int:
        return sum(s.is_required and s.coverage in GAP_COVERAGE for s in self.skills)

    def validate(self) -> None:
        if not self.candidate_id or len(self.candidate_id) > 64 or "@" in self.candidate_id:
            raise ValueError("candidate_id must be the opaque graph id (1-64 chars, not an email)")
        for name, value in (("match_score", self.match_score), ("ats_score", self.ats_score)):
            if value is not None and not 0.0 <= value <= 1.0:
                raise ValueError(f"{name} must be within 0..1, got {value}")
        if self.run_at.tzinfo is None:
            raise ValueError("run_at must be timezone-aware")
        names = [s.skill_name.strip().lower() for s in self.skills]
        if len(names) != len(set(names)):
            raise ValueError("a skill is listed twice in one match run")
        for s in self.skills:
            if s.coverage not in COVERAGE:
                raise ValueError(f"coverage must be one of {COVERAGE}, got {s.coverage!r}")


def record_match_runs(conn: Any, runs: Sequence[MatchRun], *, loaded_at: datetime | None = None) -> int:
    """MERGE runs (and replace their skill rows). Idempotent per run. Returns runs written. Doesn't commit."""
    if not runs:
        return 0
    for run in runs:
        run.validate()
    loaded = utc_naive(loaded_at or datetime.now(UTC))
    run_rows, skill_rows = {}, {}  # by run key: the last copy of a repeated run wins
    for run in runs:
        run_at = utc_naive(run.run_at)
        key = run.key
        run_rows[key] = (
            key, run.candidate_id, run.career_goal_id, run.posting_key, run.job_track or UNMAPPED_TRACK,
            round(run.match_score, 4), None if run.ats_score is None else round(run.ats_score, 4),
            run.required_skill_count, run.missing_skill_count, run.scorer_version, run_at, run_at.date(), loaded,
        )
        skill_rows[key] = [
            (key, skill_key(s.skill_name), s.skill_name[:128], s.is_required, s.coverage, run_at.date(), loaded)
            for s in run.skills
        ]
    with conn.cursor() as cur:
        create_staging(cur, "stg_fact_match_runs", "warehouse.fact_match_runs")
        insert_rows(cur, "stg_fact_match_runs", RUN_COLS, run_rows.values())
        cur.execute(merge_sql("warehouse.fact_match_runs", "stg_fact_match_runs", ["match_run_key"], RUN_COLS))
        create_staging(cur, "stg_bridge_match_run_skills", "warehouse.bridge_match_run_skills")
        insert_rows(cur, "stg_bridge_match_run_skills", SKILL_COLS, [r for rows in skill_rows.values() for r in rows])
        cur.execute(
            "DELETE FROM warehouse.bridge_match_run_skills USING stg_fact_match_runs s "
            "WHERE warehouse.bridge_match_run_skills.match_run_key = s.match_run_key"
        )
        cur.execute(
            f"INSERT INTO warehouse.bridge_match_run_skills ({', '.join(SKILL_COLS)}) "
            f"SELECT {', '.join(SKILL_COLS)} FROM stg_bridge_match_run_skills"
        )
    return len(run_rows)
