"""Company & ATS board registry (P1-7)."""

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest

from job_fetcher.http import make_client
from pipelines import lake
from pipelines.ingest import BoardFetch, board_probe_results, fetch_and_land, stage_new_postings
from pipelines.registry import store
from pipelines.registry.discover import process_submissions, recheck_paused, run_discovery
from pipelines.registry.models import BoardRef, CompanyCandidate, ProbeResult, ProbeStatus
from pipelines.registry.probe import HttpProber, SampleProber, discover_board
from pipelines.registry.sectors import gics_sector, yc_sector
from pipelines.registry.slugs import domain_slug, names_match, slug_candidates
from pipelines.registry.sources import sample_candidates, seed_candidates, sp500_candidates, yc_candidates
from pipelines.registry.urls import parse_board_url
from pipelines.transform.enrich import INDUSTRY_SECTORS
from pipelines.warehouse import apply_schema, company_key, load_postings

SAMPLES = Path(__file__).resolve().parents[2] / "mcp_servers" / "job_fetcher" / "samples"
BUCKET = "career-coach-raw"
T0 = datetime(2026, 12, 15, 3, 0, tzinfo=UTC)


# --- pure functions ----------------------------------------------------------------

@pytest.mark.parametrize("url, expected", [
    ("https://job-boards.greenhouse.io/stripe/jobs/7306915", ("greenhouse", "stripe")),
    ("https://boards.greenhouse.io/Stripe", ("greenhouse", "stripe")),
    ("https://boards.greenhouse.io/embed/job_app?for=oscar&token=123", ("greenhouse", "oscar")),
    ("https://boards-api.greenhouse.io/v1/boards/chime/jobs", ("greenhouse", "chime")),
    ("https://jobs.lever.co/palantir/abc-123", ("lever", "palantir")),
    ("https://jobs.ashbyhq.com/linear", ("ashby", "linear")),
    ("https://www.linkedin.com/jobs/view/123", None),
    ("https://jobs.eu.lever.co/acme/1", None),  # EU API host not supported yet
    ("https://boards.greenhouse.io/embed/job_app", None),
    ("ftp://jobs.lever.co/palantir", None),
])
def test_parse_board_url(url, expected):
    ref = parse_board_url(url)
    assert (ref.provider, ref.token) == expected if expected else ref is None


def test_slug_candidates_and_name_matching():
    guesses = slug_candidates("The New York Times Company", "https://www.nytimes.com", ["nyt"])
    tokens = [t for t, _ in guesses]
    assert tokens[:3] == ["nyt", "nytimes", "thenewyorktimes"]
    assert "thenewyorktimes" in tokens and "new-york-times" in tokens
    assert ("new", True) not in guesses  # first word too short to guess
    assert ("anduril", True) in slug_candidates("Anduril Industries")
    assert domain_slug("https://acme.notion.site") is None
    assert names_match("Chime Financial", "Chime Financial, Inc")
    assert names_match("sweetgreen", " sweetgreen")
    assert not names_match("Oscar Robotics", "Oscar Health")


def test_sector_maps_only_produce_known_sectors():
    assert yc_sector("B2B", "B2B -> Supply Chain and Logistics") == "logistics"
    assert yc_sector("Healthcare", "Healthcare -> Diagnostics") == "healthcare"
    assert yc_sector("Real Estate and Construction", None) is None
    assert gics_sector("Industrials", "Air Freight & Logistics") == "logistics"
    assert gics_sector("Real Estate", "Office REITs") is None
    for sector in [yc_sector("Consumer", "Consumer -> Gaming"), gics_sector("Utilities", "Electric Utilities")]:
        assert sector in INDUSTRY_SECTORS


def test_sources_parse_sample_formats():
    seeds = seed_candidates()
    assert len(seeds) >= 10 and all(len(c.boards) == 1 for c in seeds)
    sectors = {c.industry_sector for c in seeds}
    assert {"healthcare", "finance", "education", "technology"} <= sectors  # tech and non-tech
    yc = sample_candidates("yc")
    assert [c.company_name for c in yc] == ["Acme Clinics", "BrightPath Logistics", "Nowhere Robotics"]
    assert yc[0].slug_hints == ["acme-clinics"] and yc[0].industry_sector == "healthcare"
    sp = sample_candidates("sp500")
    assert [(c.company_name, c.industry_sector) for c in sp] == [
        ("Ledgerly", "finance"), ("Workday-Only Retail Corp.", "retail")]
    gov = sample_candidates("usajobs")
    assert [(c.company_name, c.boards[0].label(), c.industry_sector) for c in gov] == [
        ("Veterans Health Administration", "usajobs/vata", "government"),
        ("Sample Office With No Openings", "usajobs/vaxx", "government")]  # parent VA and disabled codes dropped
    assert yc_candidates([{"name": "X", "status": "Active", "isHiring": True, "industry": "Nope"}])[0].industry_sector is None
    assert sp500_candidates("Symbol,Security\n,\n") == []


def test_discover_board_verifies_seeds_and_guesses_others():
    prober = SampleProber()
    seed = CompanyCandidate("seed", "Oscar Health", boards=[BoardRef("greenhouse", "oscar")])
    best, err = discover_board(prober, seed)
    assert best.board == BoardRef("greenhouse", "oscar") and not err
    assert prober.calls == [BoardRef("greenhouse", "oscar")]  # known boards are not guessed around

    empty = CompanyCandidate("seed", "Relativity Space", boards=[BoardRef("greenhouse", "relativity")])
    assert discover_board(prober, empty)[0] is None  # live board without jobs is not "found"

    best, _ = discover_board(prober, sample_candidates("yc")[1])  # BrightPath: found via slug hint on Lever
    assert best.board == BoardRef("lever", "brightpath")

    # A Greenhouse board named after another company is rejected.
    clash = SampleProber({"greenhouse/acme": {"job_count": 9, "company_name": "Acme Rockets"}})
    assert discover_board(clash, CompanyCandidate("yc", "Acme Clinics Group", slug_hints=["acme"]))[0] is None

    outage = SampleProber({"greenhouse/oscar": {"error": "HTTP 503"}})
    assert discover_board(outage, seed) == (None, True)


def test_http_prober_maps_status_codes(monkeypatch):
    monkeypatch.setenv("USAJOBS_API_KEY", "k")
    monkeypatch.setenv("USAJOBS_EMAIL", "dev@example.com")
    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/v1/boards/stripe/jobs":
            return httpx.Response(200, json={"jobs": [{"id": 1, "company_name": "Stripe"}, {"id": 2}]})
        if path == "/v0/postings/palantir":
            return httpx.Response(200, json=[{"id": "a"}])
        if path == "/posting-api/job-board/linear":
            return httpx.Response(200, json={"jobs": [{"id": "x"}, {"id": "y", "isListed": False}]})
        if path == "/api/search":
            return httpx.Response(200, json={"SearchResult": {"SearchResultCountAll": 7}})
        if path == "/posting-api/job-board/flaky":
            return httpx.Response(503)
        return httpx.Response(404, json={"status": 404, "error": "Job board not found"})

    prober = HttpProber(make_client(httpx.MockTransport(handler)), min_interval=0)
    gh = prober.probe(BoardRef("greenhouse", "stripe"))
    assert (gh.status, gh.job_count, gh.api_company_name) == (ProbeStatus.OK, 2, "Stripe")
    assert prober.probe(BoardRef("lever", "palantir")).found
    assert prober.probe(BoardRef("ashby", "linear")).job_count == 1  # unlisted jobs don't count
    assert prober.probe(BoardRef("ashby", "flaky")).status is ProbeStatus.ERROR
    assert prober.probe(BoardRef("greenhouse", "gone")).status is ProbeStatus.NOT_FOUND
    assert prober.probe(BoardRef("greenhouse", "../etc")).status is ProbeStatus.NOT_FOUND
    assert prober.probe(BoardRef("usajobs", "vata")).job_count == 7
    monkeypatch.delenv("USAJOBS_API_KEY")
    assert prober.probe(BoardRef("usajobs", "vata")).status is ProbeStatus.ERROR  # no key: never a 404


def test_fetch_status_codes_become_probe_results(fake_s3):
    ok = fetch_and_land(fake_s3, BUCKET, "greenhouse", "stripe", T0, samples_dir=SAMPLES)
    results = board_probe_results([
        ok,
        BoardFetch("lever", "Gone", error="Not found", status_code=404),
        BoardFetch("ashby", "flaky", error="HTTP 502", status_code=502),
        BoardFetch("ashby", "down", error="timeout"),
    ])
    assert [r.status for r in results] == [ProbeStatus.OK, ProbeStatus.NOT_FOUND, ProbeStatus.ERROR,
                                           ProbeStatus.ERROR]
    assert results[1].board == BoardRef("lever", "gone")


# --- database ------------------------------------------------------------------------

def _discover_all(conn, at=T0):
    prober = SampleProber()
    summaries = {s: run_discovery(conn, prober, sample_candidates(s), at, workers=2) for s in ("seed", "yc", "sp500", "usajobs")}
    store.sync_dim_companies(conn, at)
    conn.commit()
    return summaries


def test_discovery_seeds_tech_and_non_tech_boards(pg_conn):
    apply_schema(pg_conn)
    s = _discover_all(pg_conn)
    assert s["seed"].found == 14 and s["seed"].not_found == 1  # relativity has no open jobs
    assert (s["yc"].found, s["yc"].not_found) == (2, 1)
    assert (s["sp500"].found, s["sp500"].not_found) == (1, 1)
    assert (s["usajobs"].found, s["usajobs"].not_found) == (1, 1)

    coverage = store.sector_coverage(pg_conn)
    assert coverage["government"] >= 2 and coverage["healthcare"] >= 3 and coverage["finance"] >= 4 and coverage["technology"] >= 2
    assert {b.label() for b in store.active_boards(pg_conn)} >= {
        "greenhouse/stripe", "lever/palantir", "ashby/linear", "greenhouse/acmeclinics", "ashby/ledgerly", "usajobs/vata"}

    row = pg_conn.execute(
        "SELECT company_name, industry_sector, industry_sector_source, ats_provider, board_token, is_active "
        "FROM warehouse.dim_companies WHERE company_key = %s", (company_key("Acme Clinics"),)).fetchone()
    assert row == ("Acme Clinics", "healthcare", "registry", "greenhouse", "acmeclinics", True)

    # Second run the same day: found companies and fresh misses are skipped; seeds re-verify.
    again = run_discovery(pg_conn, SampleProber(), sample_candidates("yc"), T0 + timedelta(days=7))
    assert again.probed == 0
    later = run_discovery(pg_conn, SampleProber(), sample_candidates("yc"), T0 + timedelta(days=29))
    assert later.probed == 1  # the miss is retried after 4 weeks
    capped = run_discovery(pg_conn, SampleProber(), sample_candidates("seed"), T0, max_candidates=1)
    assert capped.probed == 15 and capped.skipped_by_cap == 0


def test_auto_pause_after_three_404s_and_recheck(pg_conn):
    apply_schema(pg_conn)
    _discover_all(pg_conn)
    gone = BoardRef("greenhouse", "oscar")
    for i in range(2):
        counts = store.record_probe_results(pg_conn, [ProbeResult(gone, ProbeStatus.NOT_FOUND)], T0)
        assert counts["paused"] == 0
    store.record_probe_results(pg_conn, [ProbeResult(gone, ProbeStatus.ERROR, error="timeout")], T0)
    assert gone in store.active_boards(pg_conn)  # errors don't count toward the pause
    counts = store.record_probe_results(pg_conn, [ProbeResult(gone, ProbeStatus.NOT_FOUND)], T0)
    assert counts["paused"] == 1 and gone not in store.active_boards(pg_conn)
    store.sync_dim_companies(pg_conn, T0)
    assert pg_conn.execute(
        "SELECT is_active, consecutive_failures FROM warehouse.dim_companies WHERE company_key = %s",
        (company_key("Oscar Health"),)).fetchone() == (False, 3)

    # Not due for a recheck yet; a week later it answers again and comes back.
    assert recheck_paused(pg_conn, SampleProber(), T0 + timedelta(days=1))["rechecked"] == 0
    assert recheck_paused(pg_conn, SampleProber(), T0 + timedelta(days=8)) == {"rechecked": 1, "reactivated": 1}
    assert gone in store.active_boards(pg_conn)


def test_success_resets_failures(pg_conn):
    apply_schema(pg_conn)
    _discover_all(pg_conn)
    b = BoardRef("lever", "palantir")
    store.record_probe_results(pg_conn, [ProbeResult(b, ProbeStatus.NOT_FOUND)] * 2, T0)
    store.record_probe_results(pg_conn, [ProbeResult(b, ProbeStatus.OK, 5)], T0)
    store.record_probe_results(pg_conn, [ProbeResult(b, ProbeStatus.NOT_FOUND)] * 2, T0)
    assert b in store.active_boards(pg_conn)


def test_user_submissions(pg_conn):
    apply_schema(pg_conn)
    with pytest.raises(ValueError):
        store.submit_board_url(pg_conn, "https://www.linkedin.com/jobs/view/1", T0)
    store.submit_board_url(pg_conn, "https://job-boards.greenhouse.io/acmeclinics/jobs/1", T0)
    store.submit_board_url(pg_conn, "https://job-boards.greenhouse.io/acmeclinics", T0)  # same board: one row
    store.submit_board_url(pg_conn, "https://jobs.lever.co/nosuchco/1", T0, company_name="No Such Co")
    pg_conn.commit()
    assert len(store.pending_submissions(pg_conn)) == 2
    assert process_submissions(pg_conn, SampleProber(), T0) == {"accepted": 1, "rejected": 1, "pending": 0}
    assert BoardRef("greenhouse", "acmeclinics") in store.active_boards(pg_conn)
    name, source = pg_conn.execute(
        "SELECT company_name, discovery_source FROM ops.company_boards WHERE board_token = 'acmeclinics'").fetchone()
    assert (name, source) == ("Acme Clinics", "user_url")  # name from the Greenhouse API
    # A rejected board can be submitted again.
    store.submit_board_url(pg_conn, "https://jobs.lever.co/nosuchco", T0)
    assert [s.board.token for s in store.pending_submissions(pg_conn)] == ["nosuchco"]


def test_loader_files_postings_under_registry_company(pg_conn, fake_s3):
    """Lever only gives the token ("palantir"); the registry names the company and its sector."""
    apply_schema(pg_conn)
    _discover_all(pg_conn)
    fetches = [fetch_and_land(fake_s3, BUCKET, p, b, T0, samples_dir=SAMPLES)
               for p, b in [("lever", "palantir"), ("greenhouse", "stripe"), ("usajobs", "vata")]]
    summary = stage_new_postings(pg_conn, fake_s3, BUCKET, fetches, T0)
    load_postings(pg_conn, lake.read_staged(fake_s3, BUCKET, summary.postings_key), summary.postings_key)
    pg_conn.commit()
    rows = dict(pg_conn.execute(
        "SELECT f.source, c.company_name || '|' || f.industry_sector FROM warehouse.fact_job_postings f "
        "JOIN warehouse.dim_companies c ON c.company_key = f.company_key").fetchall())
    assert rows == {"lever": "Palantir Technologies|technology", "greenhouse": "Stripe|finance",
                    "usajobs": "Veterans Health Administration|government"}
    assert pg_conn.execute("SELECT COUNT(*) FROM warehouse.dim_companies WHERE normalized_name = 'palantir'"
                           ).fetchone()[0] == 0
