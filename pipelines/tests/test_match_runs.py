"""P2-5: match runs in the warehouse (fact_match_runs + bridge_match_run_skills)."""

from datetime import UTC, datetime, timedelta

import pytest
from pipelines.warehouse import (
    MatchRun,
    MatchSkill,
    apply_schema,
    record_match_runs,
    skill_key,
)

T0 = datetime(2026, 12, 17, 9, 0, tzinfo=UTC)
POSTING = "a" * 64


def _run(**kw) -> MatchRun:
    base = {"candidate_id": "cand_x", "posting_key": POSTING, "match_score": 0.5, "run_at": T0, "scorer_version": "t",
                "ats_score": 0.72, "job_track": "Backend & Distributed Systems", "skills": (
                    MatchSkill("Python", True, "covered"), MatchSkill("Kafka", True, "transferable"),
                    MatchSkill("Rust", True, "missing"), MatchSkill("Java", True, "excluded"),
                    MatchSkill("Terraform", False, "missing"))}
    return MatchRun(**{**base, **kw})


def test_counts_and_key():
    run = _run()
    assert (run.required_skill_count, run.missing_skill_count) == (4, 2)  # missing + excluded, required only
    assert run.key == _run().key and len(run.key) == 64
    assert run.key != _run(run_at=T0 + timedelta(seconds=1)).key
    assert run.key == _run(run_at=T0.astimezone(UTC).replace(tzinfo=UTC)).key


@pytest.mark.parametrize("bad", [
    {"candidate_id": "jie@example.com"}, {"candidate_id": ""}, {"match_score": 1.2}, {"ats_score": 72.0},
    {"run_at": datetime(2026, 12, 17)},  # noqa: DTZ001 (naive on purpose)
    {"skills": (MatchSkill("Python", True, "covered"), MatchSkill("python", False, "missing"))},
    {"skills": (MatchSkill("Python", True, "partial"),)},
])
def test_validate_refuses(bad):
    with pytest.raises(ValueError):
        _run(**bad).validate()


def test_record_is_idempotent(pg_conn):
    apply_schema(pg_conn)
    assert record_match_runs(pg_conn, [_run(), _run(job_track=None, match_score=0.4)], loaded_at=T0) == 1
    pg_conn.commit()
    assert record_match_runs(pg_conn, [_run(skills=(MatchSkill("Python", True, "covered"),))], loaded_at=T0) == 1
    pg_conn.commit()
    row = pg_conn.execute("SELECT job_track, match_score, ats_score, required_skill_count, missing_skill_count, "
                          "run_date FROM warehouse.fact_match_runs").fetchall()
    assert len(row) == 1
    assert row[0][0] == "Backend & Distributed Systems" and float(row[0][1]) == 0.5
    assert (row[0][3], row[0][4], str(row[0][5])) == (1, 0, "2026-12-17")
    skills = pg_conn.execute("SELECT skill_key, skill_name, coverage FROM warehouse.bridge_match_run_skills").fetchall()
    assert skills == [(skill_key("Python"), "Python", "covered")]  # replaced, not appended


def test_unmapped_track_and_empty_batch(pg_conn):
    apply_schema(pg_conn)
    assert record_match_runs(pg_conn, []) == 0
    record_match_runs(pg_conn, [_run(job_track=None)], loaded_at=T0)
    assert pg_conn.execute("SELECT job_track FROM warehouse.fact_match_runs").fetchone()[0] == "unmapped"
