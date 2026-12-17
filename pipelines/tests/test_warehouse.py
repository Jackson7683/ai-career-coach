import re
from datetime import UTC, datetime, timedelta

from pipelines.lake import StagedPosting
from pipelines.transform import Compensation, JobPosting, JobSource, WorkplaceType, fingerprint_posting
from pipelines.warehouse import (
    PostgresDedupStore, apply_schema, check_warehouse, company_key, load_postings, refresh_seen_metadata, schema_sql,
)
from pipelines.warehouse.db import merge_sql, normalize_company

T0 = datetime(2026, 12, 13, 12, 0, tzinfo=UTC)


def _posting(job_id="1", title="Senior Backend Engineer", company="Acme Inc.", desc=None, **kw) -> JobPosting:
    desc = desc or "Requirements\n- Python and PostgreSQL\nNice to have\n- Kafka\nThis role is hybrid in Boston."
    return JobPosting(source=JobSource.GREENHOUSE, source_job_id=job_id, board="acme", company=company,
                      title=title, description_text=desc, **kw)


def _staged(p: JobPosting, at=T0) -> StagedPosting:
    return StagedPosting(fingerprint=fingerprint_posting(p), posting=p, first_seen_at=at, raw_s3_key="raw/x.json")


def _scalar(conn, sql, *args):
    with conn.cursor() as cur:
        cur.execute(sql, args)
        return cur.fetchone()[0]


# --- no database needed -----------------------------------------------------------

def test_schema_avoids_postgres_only_features():
    sql = schema_sql().upper()
    code = "\n".join(line.split("--", 1)[0] for line in sql.splitlines())
    for banned in ("SERIAL", "JSONB", " TEXT", "ON CONFLICT", "[]", "IDENTITY"):
        assert banned not in code, banned
    assert not re.search(r"\bCHECK\s*\(", code)
    for table in ("DIM_SKILLS", "DIM_COMPANIES", "FACT_JOB_POSTINGS", "BRIDGE_JOB_SKILLS"):
        assert f"WAREHOUSE.{table}" in sql
    for col in ("INDUSTRY_SECTOR", "WORK_MODE", "SENIORITY_LEVEL"):
        assert col in sql


def test_merge_sql_shape():
    sql = merge_sql("w.t", "stg", ["k"], ["k", "a", "b"], update={"b": "GREATEST(t.b, s.b)"})
    assert sql == ("MERGE INTO w.t AS t USING stg AS s ON t.k = s.k WHEN MATCHED THEN UPDATE SET a = s.a, "
                   "b = GREATEST(t.b, s.b) WHEN NOT MATCHED THEN INSERT (k, a, b) VALUES (s.k, s.a, s.b)")


def test_company_normalization():
    assert normalize_company("  Acme   Inc. ") == "acme"
    assert company_key("Acme, Inc.") == company_key("acme")
    assert company_key("Acme") != company_key("Acme Labs")


# --- Postgres ---------------------------------------------------------------------

def test_apply_schema_is_idempotent(pg_conn):
    apply_schema(pg_conn)
    apply_schema(pg_conn)
    pg_conn.commit()
    tables = {r[0] for r in pg_conn.execute(
        "SELECT table_schema || '.' || table_name FROM information_schema.tables "
        "WHERE table_schema IN ('warehouse', 'ops')").fetchall()}
    assert tables == {"warehouse.dim_companies", "warehouse.dim_skills", "warehouse.fact_job_postings",
                      "warehouse.bridge_job_skills", "warehouse.fact_match_runs",
                      "warehouse.bridge_match_run_skills", "ops.posting_fingerprints", "ops.company_boards",
                      "ops.discovery_candidates", "ops.board_submissions"}


def test_dedup_store_bumps_duplicates_only(pg_conn):
    apply_schema(pg_conn)
    store = PostgresDedupStore(pg_conn)
    a, b = _posting("1"), _posting("2", title="Data Analyst")
    copy_of_a = a.model_copy(update={"source": JobSource.LEVER, "source_job_id": "zz"})  # cross-source repost

    first = store.upsert_many([a, b, copy_of_a], seen_at=T0, posting_s3_key="postings/k1.jsonl")
    assert [r.is_new for r in first] == [True, True, False]
    assert first[0].record.frequency_index == 2

    later = T0 + timedelta(hours=6)
    again = store.upsert(a, seen_at=later)
    assert not again.is_new
    assert again.record.frequency_index == 3
    assert again.record.first_seen_at == T0 and again.record.last_seen_at == later
    assert store.get(fingerprint_posting(b)).frequency_index == 1
    assert store.get("0" * 64) is None
    assert _scalar(pg_conn, "SELECT COUNT(*) FROM ops.posting_fingerprints") == 2


def test_load_populates_star_schema_with_slices(pg_conn):
    apply_schema(pg_conn)
    remote = _posting("2", title="Registered Nurse", company="Mercy Health",
                      desc="Provide patient care at our hospital. BLS required. Remote triage shifts.",
                      workplace_type=WorkplaceType.REMOTE,
                      compensation=Compensation(currency="USD", min_amount=80000, max_amount=95000, interval="year"))
    staged = [_staged(_posting("1")), _staged(remote)]
    stats = load_postings(pg_conn, staged, "postings/dt=2026-12-13/a.jsonl", loaded_at=T0)
    pg_conn.commit()
    assert (stats.postings, stats.companies) == (2, 2)

    rows = pg_conn.execute(
        "SELECT f.title, f.work_mode, f.seniority_level, f.industry_sector, c.company_name, f.salary_min, "
        "f.first_seen_date, f.skill_count FROM warehouse.fact_job_postings f "
        "JOIN warehouse.dim_companies c USING (company_key) ORDER BY f.title").fetchall()
    assert rows[0][:5] == ("Registered Nurse", "remote", "mid", "healthcare", "Mercy Health")
    assert float(rows[0][5]) == 80000.0
    assert rows[1][:4] == ("Senior Backend Engineer", "hybrid", "senior", "other")
    assert str(rows[1][6]) == "2026-12-13"

    skills = dict(pg_conn.execute(
        "SELECT s.skill_name, b.is_required FROM warehouse.bridge_job_skills b "
        "JOIN warehouse.dim_skills s USING (skill_key) JOIN warehouse.fact_job_postings f USING (posting_key) "
        "WHERE f.source_job_id = '1'").fetchall())
    assert skills == {"Python": True, "PostgreSQL": True, "Kafka": False}
    assert check_warehouse(pg_conn).ok


def test_reload_is_idempotent_and_keeps_first_seen(pg_conn):
    apply_schema(pg_conn)
    p = _posting("1")
    load_postings(pg_conn, [_staged(p)], "k1", loaded_at=T0)
    load_postings(pg_conn, [_staged(p, at=T0 + timedelta(days=1))], "k2", loaded_at=T0 + timedelta(days=1))
    pg_conn.commit()
    assert _scalar(pg_conn, "SELECT COUNT(*) FROM warehouse.fact_job_postings") == 1
    assert _scalar(pg_conn, "SELECT COUNT(*) FROM warehouse.bridge_job_skills") == 3
    assert _scalar(pg_conn, "SELECT COUNT(*) FROM warehouse.dim_skills") == 3
    first, last = pg_conn.execute("SELECT first_seen_at, last_seen_at FROM warehouse.fact_job_postings").fetchone()
    assert first == T0.replace(tzinfo=None) and last == (T0 + timedelta(days=1)).replace(tzinfo=None)


def test_registry_sector_wins_over_inferred(pg_conn):
    apply_schema(pg_conn)
    key = company_key("Acme Inc.")
    pg_conn.execute(
        "INSERT INTO warehouse.dim_companies (company_key, company_name, normalized_name, industry_sector, "
        "industry_sector_source, ats_provider, board_token, is_active, consecutive_failures, first_seen_at, "
        "last_seen_at, updated_at) VALUES (%s, 'Acme', 'acme', 'manufacturing', 'registry', 'greenhouse', "
        "'acme', FALSE, 3, %s, %s, %s)", (key, T0, T0, T0))
    load_postings(pg_conn, [_staged(_posting("1"))], "k1", loaded_at=T0)
    sector, active, failures = pg_conn.execute(
        "SELECT industry_sector, is_active, consecutive_failures FROM warehouse.dim_companies").fetchone()
    assert (sector, active, failures) == ("manufacturing", False, 3)
    assert _scalar(pg_conn, "SELECT industry_sector FROM warehouse.fact_job_postings") == "manufacturing"


def test_refresh_copies_dedup_counters(pg_conn):
    apply_schema(pg_conn)
    store = PostgresDedupStore(pg_conn)
    p = _posting("1")
    store.upsert(p, seen_at=T0)
    load_postings(pg_conn, [_staged(p)], "k1", loaded_at=T0)
    store.upsert(p, seen_at=T0 + timedelta(hours=6))
    store.upsert(p, seen_at=T0 + timedelta(hours=12))
    assert refresh_seen_metadata(pg_conn) == 1
    assert refresh_seen_metadata(pg_conn) == 0
    freq, last = pg_conn.execute("SELECT frequency_index, last_seen_at FROM warehouse.fact_job_postings").fetchone()
    assert freq == 3 and last == (T0 + timedelta(hours=12)).replace(tzinfo=None)
    assert _scalar(pg_conn, "SELECT last_seen_at FROM warehouse.dim_companies") == last


def test_check_warehouse_flags_bad_rows(pg_conn):
    apply_schema(pg_conn)
    load_postings(pg_conn, [_staged(_posting("1"))], "k1", loaded_at=T0)
    pg_conn.execute("UPDATE warehouse.fact_job_postings SET work_mode = 'flexible'")
    check = check_warehouse(pg_conn)
    assert not check.ok and check.bad_work_mode == 1


def test_load_empty_batch(pg_conn):
    apply_schema(pg_conn)
    assert load_postings(pg_conn, [], "k").postings == 0
