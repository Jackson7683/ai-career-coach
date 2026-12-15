"""Company & ATS board discovery (P1-7): fills the registry that `ats_ingestion` polls.

Weekly:

1. `discover` (one mapped task per source, run one at a time) probes the
   public Greenhouse / Lever / Ashby APIs for each candidate company:
   - `seed`: hand-checked boards in `pipelines/registry/data/seed_boards.json`
     (tech and non-tech: healthcare, finance, education, logistics, media, ...);
   - `yc`: active, hiring Y Combinator companies from yc-oss/api (boards guessed
     from the company's slug, domain and name);
   - `sp500`: the S&P 500 list (Wikipedia-derived data package, CC BY-SA 4.0);
   - `usajobs`: federal agencies from the USAJobs code list; each agency code
     is a board polled through the USAJobs Search API. Skipped (not failed)
     when `USAJOBS_API_KEY` / `USAJOBS_EMAIL` are missing.
   Boards with open jobs land in `ops.company_boards`; every outcome goes to
   `ops.discovery_candidates`, so misses are only retried after 4 weeks.
2. `process_submissions` checks user-pasted job URLs (`ops.board_submissions`,
   added with `pipelines.registry.submit_board_url` or
   `scripts/submit_board_url.py`).
3. `recheck_paused` probes boards that `ats_ingestion` paused after 3
   consecutive 404s; boards that answer with jobs again are re-activated.
4. `sync_registry` mirrors each company's primary board into
   `warehouse.dim_companies` and reports active boards per sector.

`{"use_samples": true}` (or `ATS_USE_SAMPLES=true`) uses fictional sample
directories and canned API answers: no network. Adzuna is not a source (its API
terms need a commercial licence for this use). Legal ingestion only: public ATS
APIs and public directories, no scraping.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow.sdk import Param, dag, get_current_context, task

PG_CONN_ID = "warehouse_postgres"
USE_SAMPLES_DEFAULT = os.environ.get("ATS_USE_SAMPLES", "false").lower() in {"1", "true", "yes"}
SOURCES = ["seed", "yc", "sp500", "usajobs"]


def _pg_conn():
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return PostgresHook(postgres_conn_id=PG_CONN_ID).get_conn()


def _prober(use_samples: bool):
    from pipelines.registry.probe import HttpProber, SampleProber

    return SampleProber() if use_samples else HttpProber()


@dag(
    dag_id="company_discovery",
    schedule="0 3 * * 1",  # Mondays 03:00 UTC
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
    params={
        "use_samples": Param(USE_SAMPLES_DEFAULT, type="boolean",
                             description="Use the sample directories and canned API answers (no network)."),
        "sources": Param(SOURCES, type="array", description="Candidate sources: seed, yc, sp500, usajobs."),
        "max_candidates": Param(2000, type="integer", minimum=1,
                                description="Cap on companies probed per source per run (seed rows always run)."),
        "workers": Param(4, type="integer", minimum=1, maximum=8,
                         description="Parallel probes (each ATS host still gets at most 4 requests/s)."),
    },
    tags=["ingestion", "registry", "p1-7"],
    doc_md=__doc__,
)
def company_discovery():
    @task
    def ensure_schema() -> list[str]:
        from pipelines.warehouse import apply_schema

        conn = _pg_conn()
        try:
            apply_schema(conn)
            conn.commit()
        finally:
            conn.close()
        return list(get_current_context()["params"]["sources"])

    @task(max_active_tis_per_dagrun=1, map_index_template="{{ source }}",
          execution_timeout=timedelta(hours=3))
    def discover(source: str) -> dict:
        from pipelines.ingest import now_utc
        from pipelines.registry.discover import run_discovery
        from pipelines.registry.sources import fetch_candidates, sample_candidates

        context = get_current_context()
        context["source"] = source
        params = context["params"]
        use_samples = params["use_samples"]
        if source == "usajobs" and not use_samples:
            from job_fetcher.connectors.usajobs import has_credentials

            if not has_credentials():
                return {"source": source, "skipped": "USAJOBS_API_KEY / USAJOBS_EMAIL not set"}
        candidates = sample_candidates(source) if use_samples else fetch_candidates(source)
        conn = _pg_conn()
        try:
            summary = run_discovery(conn, _prober(use_samples), candidates, now_utc(),
                                    max_candidates=params["max_candidates"], workers=params["workers"])
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
        finally:
            conn.close()
        return {"source": source, **summary.to_dict()}

    @task
    def process_submissions() -> dict:
        from pipelines.ingest import now_utc
        from pipelines.registry.discover import process_submissions as run

        conn = _pg_conn()
        try:
            counts = run(conn, _prober(get_current_context()["params"]["use_samples"]), now_utc())
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
        finally:
            conn.close()
        return counts

    @task
    def recheck_paused() -> dict:
        from pipelines.ingest import now_utc
        from pipelines.registry.discover import recheck_paused as run

        conn = _pg_conn()
        try:
            counts = run(conn, _prober(get_current_context()["params"]["use_samples"]), now_utc())
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
        finally:
            conn.close()
        return counts

    @task
    def sync_registry() -> dict:
        from pipelines.ingest import now_utc
        from pipelines.registry.store import sector_coverage, sync_dim_companies

        conn = _pg_conn()
        try:
            companies = sync_dim_companies(conn, now_utc())
            coverage = sector_coverage(conn)
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
        finally:
            conn.close()
        if not coverage:
            raise ValueError("The registry has no active boards after discovery")
        non_tech = sum(n for s, n in coverage.items() if s not in {"technology", "unknown"})
        return {"companies": companies, "active_boards_by_sector": coverage, "non_tech_active_boards": non_tech}

    # One step at a time: they all write ops.company_boards.
    discovered = discover.expand(source=ensure_schema())
    discovered >> process_submissions() >> recheck_paused() >> sync_registry()


company_discovery()
