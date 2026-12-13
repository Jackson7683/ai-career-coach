import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from pipelines import lake
from pipelines.ingest import BoardFetch, fetch_and_land, postings_from_raw, stage_new_postings
from pipelines.warehouse import apply_schema, check_warehouse, load_postings, refresh_seen_metadata

SAMPLES = Path(__file__).resolve().parents[2] / "mcp_servers" / "job_fetcher" / "samples"
BUCKET = "career-coach-raw"
T0 = datetime(2026, 12, 13, 6, 0, tzinfo=UTC)
BOARDS = [("greenhouse", "stripe"), ("lever", "palantir"), ("ashby", "linear")]


def _land_all(s3, at):
    return [fetch_and_land(s3, BUCKET, p, b, at, samples_dir=SAMPLES) for p, b in BOARDS]


def test_fetch_and_land_samples(fake_s3):
    fetches = _land_all(fake_s3, T0)
    assert all(f.error is None and f.job_count > 0 for f in fetches)
    raw_keys = sorted(k for _, k in fake_s3.objects)
    assert raw_keys[0].startswith("raw/ashby/linear/dt=2026-12-13/")
    # Raw is stored exactly as the API returned it.
    landed = json.loads(fake_s3.objects[(BUCKET, fetches[0].raw_key)])
    assert landed == json.loads((SAMPLES / "raw" / "greenhouse_stripe_jobs_list.json").read_text())


def test_fetch_errors_are_reported_not_raised(fake_s3):
    bad = fetch_and_land(fake_s3, BUCKET, "greenhouse", "nope", T0, samples_dir=SAMPLES)
    assert bad.error and bad.raw_key is None
    assert fetch_and_land(fake_s3, BUCKET, "linkedin", "x", T0, samples_dir=SAMPLES).error


def test_postings_from_raw_respects_limit():
    raw = json.loads((SAMPLES / "raw" / "greenhouse_stripe_jobs_list.json").read_text())
    assert len(postings_from_raw("greenhouse", "stripe", raw, limit=1)) == 1


def test_end_to_end_ingest_then_load(pg_conn, fake_s3):
    """Both DAGs' steps in order: land raw, stage new postings, load, re-run with duplicates."""
    apply_schema(pg_conn)
    pg_conn.commit()
    fetches = _land_all(fake_s3, T0)
    fetched = sum(f.job_count for f in fetches)
    # The Stripe sample lists the same trimmed posting under two job ids: one dedups.
    total = fetched - 1

    first = stage_new_postings(pg_conn, fake_s3, BUCKET, fetches, T0)
    assert (first.fetched, first.new, first.duplicates) == (fetched, total, 1)
    staged = lake.read_staged(fake_s3, BUCKET, first.postings_key)
    assert len(staged) == total and all(s.raw_s3_key for s in staged)
    load_postings(pg_conn, staged, first.postings_key)
    refresh_seen_metadata(pg_conn)
    pg_conn.commit()

    # Second run 6h later: same postings, so nothing new is staged; only counters move.
    later = T0 + timedelta(hours=6)
    second = stage_new_postings(pg_conn, fake_s3, BUCKET, _land_all(fake_s3, later), later)
    assert (second.new, second.duplicates, second.postings_key) == (0, fetched, None)
    assert refresh_seen_metadata(pg_conn) == total
    pg_conn.commit()

    rows = pg_conn.execute(
        "SELECT work_mode, seniority_level, industry_sector, frequency_index FROM warehouse.fact_job_postings"
    ).fetchall()
    assert len(rows) == total
    assert all(r[0] and r[1] and r[2] for r in rows)
    assert sorted(r[3] for r in rows) == [2] * (total - 1) + [4]  # the reposted one was fetched 4 times
    assert check_warehouse(pg_conn).ok
    assert pg_conn.execute("SELECT COUNT(*) FROM warehouse.bridge_job_skills").fetchone()[0] > 0


def test_failed_s3_write_rolls_back_dedup(pg_conn, fake_s3):
    apply_schema(pg_conn)
    pg_conn.commit()
    fetches = _land_all(fake_s3, T0)
    fake_s3.fail_puts = True
    with pytest.raises(OSError):
        stage_new_postings(pg_conn, fake_s3, BUCKET, fetches, T0)
    assert pg_conn.execute("SELECT COUNT(*) FROM ops.posting_fingerprints").fetchone()[0] == 0
    fake_s3.fail_puts = False
    assert stage_new_postings(pg_conn, fake_s3, BUCKET, fetches, T0).new > 0


def test_failed_boards_are_listed(pg_conn, fake_s3):
    apply_schema(pg_conn)
    pg_conn.commit()
    summary = stage_new_postings(pg_conn, fake_s3, BUCKET, [BoardFetch("lever", "gone", error="404")], T0)
    assert summary.failed_boards == ["lever/gone"] and summary.new == 0
