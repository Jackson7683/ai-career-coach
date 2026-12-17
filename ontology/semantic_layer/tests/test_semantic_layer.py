"""P2-5: the dbt MetricFlow semantic layer, end to end on a throwaway Postgres database.

Loads a few postings and match runs, runs `dbt build` and `mf validate-configs`, then
queries the four blueprint metrics through `scripts/semantic_layer.py` (what
`npm run metrics` runs). Needs the `semantic` dependency group
(`uv sync --all-packages --group semantic`) and the stack's Postgres; skips without them.
"""

from __future__ import annotations

import csv
import os
import shutil
import subprocess
import sys
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pipelines.lake import StagedPosting
from pipelines.transform import (
    JobPosting,
    JobSource,
    WorkplaceType,
    fingerprint_posting,
)
from pipelines.warehouse import (
    MatchRun,
    MatchSkill,
    apply_schema,
    load_postings,
    record_match_runs,
)

REPO_ROOT = Path(__file__).resolve().parents[3]
WRAPPER = REPO_ROOT / "scripts" / "semantic_layer.py"
DSN = os.environ.get("WAREHOUSE_TEST_DSN", "postgresql://coach:coach_local_pw@localhost:5432/career_coach")
T0 = datetime(2026, 12, 15, 12, 0, tzinfo=UTC)  # newest posting; the active window is 3 days back from here
BACKEND, NURSING = "Backend & Distributed Systems", "Clinical Nursing"


def _posting(job_id, title, company, desc, mode, at):
    p = JobPosting(source=JobSource.GREENHOUSE, source_job_id=job_id, board=company.lower(), company=company,
                   title=title, description_text=desc, workplace_type=mode)
    return StagedPosting(fingerprint=fingerprint_posting(p), posting=p, first_seen_at=at, raw_s3_key="raw/x.json")


POSTINGS = [
    _posting("1", "Senior Backend Engineer", "Acme", "Requirements\n- Python and PostgreSQL\nNice to have\n- Kafka",
             WorkplaceType.HYBRID, T0),
    _posting("2", "Registered Nurse", "Mercy Health", "Requirements\n- BLS certification\n- Patient care",
             WorkplaceType.REMOTE, T0 - timedelta(days=1)),
    # Closed: its board kept answering (posting 5 seen today) without it for 10 days.
    _posting("3", "Backend Engineer", "Beta Corp", "Requirements\n- Python\n- Kafka", WorkplaceType.REMOTE,
             T0 - timedelta(days=10)),
    _posting("5", "Site Reliability Engineer", "Beta Corp", "Requirements\n- Terraform", WorkplaceType.ONSITE, T0),
    # Outage: nothing on this board was seen for 10 days, so its posting stays active.
    _posting("6", "Data Engineer", "Delta Data", "Requirements\n- Python", WorkplaceType.REMOTE,
             T0 - timedelta(days=10)),
    # Paused board (repeated 404s): inactive although seen today.
    _posting("7", "Platform Engineer", "Echo Labs", "Requirements\n- Kafka", WorkplaceType.ONSITE, T0),
    _posting("4", "Financial Analyst", "Gamma Bank", "Requirements\n- Excel and financial modeling",
             WorkplaceType.ONSITE, T0 - timedelta(days=2)),
]


def _runs(keys):
    def run(posting, track, score, at, *skills):
        return MatchRun("cand_example", keys[posting], score, at, "test", ats_score=0.5, job_track=track,
                        skills=tuple(MatchSkill(*s) for s in skills))
    return [
        run("1", BACKEND, 0.8, T0, ("Python", True, "covered"), ("PostgreSQL", True, "missing"),
            ("Kafka", False, "transferable")),
        run("3", BACKEND, 0.6, T0 - timedelta(days=5), ("Python", True, "covered"), ("Kafka", True, "missing")),
        run("2", NURSING, 0.2, T0 - timedelta(days=40), ("BLS", True, "excluded")),  # outside the 30-day window
    ]


@pytest.fixture(scope="module")
def semantic_db():
    psycopg = pytest.importorskip("psycopg")
    if shutil.which("mf", path=str(Path(sys.executable).parent)) is None:
        pytest.skip("dbt / MetricFlow not installed: uv sync --all-packages --group semantic")
    try:
        admin = psycopg.connect(DSN, autocommit=True, connect_timeout=3)
    except psycopg.OperationalError as exc:
        pytest.skip(f"Postgres not reachable: {exc}")
    name = f"semantic_test_{uuid.uuid4().hex[:12]}"
    admin.execute(f"CREATE DATABASE {name}")
    info = psycopg.conninfo.conninfo_to_dict(DSN)
    try:
        with psycopg.connect(psycopg.conninfo.make_conninfo(DSN, dbname=name)) as conn:
            apply_schema(conn)
            load_postings(conn, POSTINGS, "postings/test.jsonl", loaded_at=T0)
            keys = dict(conn.execute("SELECT source_job_id, posting_key FROM warehouse.fact_job_postings").fetchall())
            record_match_runs(conn, _runs(keys), loaded_at=T0)
            conn.execute("UPDATE warehouse.dim_companies SET is_active = FALSE, ats_provider = 'greenhouse', "
                         "board_token = 'echo labs' WHERE company_name = 'Echo Labs'")
            conn.commit()
        env = {**os.environ, "POSTGRES_HOST": info.get("host", "localhost"), "POSTGRES_PORT": str(info.get("port", 5432)),
               "POSTGRES_USER": info["user"], "POSTGRES_PASSWORD": info["password"], "POSTGRES_DB": name,
               "PATH": f"{Path(sys.executable).parent}{os.pathsep}{os.environ.get('PATH', '')}"}
        _run(env, "dbt", "build", "--quiet")
        yield env
    finally:
        admin.execute(f"DROP DATABASE {name} WITH (FORCE)")
        admin.close()


def _run(env, *args) -> str:
    out = subprocess.run([sys.executable, str(WRAPPER), *args], env=env, capture_output=True, text=True, timeout=300,
                         check=False)
    assert out.returncode == 0, out.stdout + out.stderr
    return out.stdout


def _query(env, tmp_path, metrics, group_by, *extra) -> list[dict[str, str]]:
    path = tmp_path / f"{uuid.uuid4().hex}.csv"
    _run(env, "mf", "query", "--metrics", metrics, "--group-by", group_by, "--csv", str(path), *extra)
    with path.open() as f:
        return list(csv.DictReader(f))


def test_configs_validate(semantic_db):
    out = _run(semantic_db, "mf", "validate-configs")
    assert "ERRORS: 0" in out


def test_remote_hybrid_ratio(semantic_db, tmp_path):
    rows = _query(semantic_db, tmp_path, "remote_hybrid_ratio,total_tracked_jobs,remote_jobs_count,hybrid_jobs_count",
                  "posting__industry_sector")
    by_sector = {r["posting__industry_sector"]: r for r in rows}
    assert sum(int(r["total_tracked_jobs"]) for r in rows) == 7
    assert sum(int(r["remote_jobs_count"]) for r in rows) == 3
    assert sum(int(r["hybrid_jobs_count"]) for r in rows) == 1
    assert float(by_sector["healthcare"]["remote_hybrid_ratio"]) == 1.0


def test_avg_match_score_by_track(semantic_db, tmp_path):
    rows = _query(semantic_db, tmp_path, "avg_match_score_by_track,total_match_runs", "match_run__job_track")
    got = {r["match_run__job_track"]: (round(float(r["avg_match_score_by_track"]), 4), int(r["total_match_runs"]))
           for r in rows}
    assert got == {BACKEND: (0.7, 2), NURSING: (0.2, 1)}


def test_top_missing_skills_30d(semantic_db, tmp_path):
    day = T0.date().isoformat()
    rows = _query(semantic_db, tmp_path, "top_missing_skills_30d", "metric_time__day,match_skill__gap_skill_name",
                  "--start-time", day, "--end-time", day)
    got = {r["match_skill__gap_skill_name"]: int(float(r["top_missing_skills_30d"] or 0)) for r in rows}
    got = {skill: n for skill, n in got.items() if n}  # covered skills show up with 0
    # Kafka was missing 5 days ago, PostgreSQL today; BLS (excluded) was 40 days ago, outside the window.
    assert got == {"Kafka": 1, "PostgreSQL": 1}


def test_skill_market_unlock_rate(semantic_db, tmp_path):
    rows = _query(semantic_db, tmp_path, "skill_market_unlock_rate,skill_demand_count", "skill__skill_name")
    got = {r["skill__skill_name"]: (int(r["skill_market_unlock_rate"]), int(r["skill_demand_count"])) for r in rows}
    assert got["Python"] == (2, 3)  # Acme + Delta Data (outage); the closed Beta Corp posting doesn't count
    assert got["Kafka"] == (1, 3)  # Acme only: Beta Corp's closed, Echo Labs' board is paused


def test_active_means_still_listed_not_recent(semantic_db, tmp_path):
    rows = _query(semantic_db, tmp_path, "active_jobs_count,total_tracked_jobs", "posting__company_name")
    got = {r["posting__company_name"]: (int(r["active_jobs_count"]), int(r["total_tracked_jobs"])) for r in rows}
    assert got == {
        "Acme": (1, 1),
        "Mercy Health": (1, 1),
        "Gamma Bank": (1, 1),
        "Beta Corp": (1, 2),  # the posting missing from 10 days of successful fetches is closed
        "Delta Data": (1, 1),  # no fetch succeeded for 10 days: an outage, so it stays active
        "Echo Labs": (0, 1),  # board paused after repeated 404s
    }
