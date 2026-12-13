"""ATS ingestion: public ATS boards -> S3 raw JSON -> dedup + guards -> staged postings in S3.

Every 6 hours, for each board (Airflow Variable `ats_boards`, else the defaults
in `pipelines.ingest`, plus active boards in `warehouse.dim_companies`):

1. `fetch_board` (one mapped task per board) calls the public ATS API and lands
   the response unchanged under `raw/{provider}/{board}/dt=.../`.
2. `stage_postings` normalizes, dedups against `ops.posting_fingerprints`
   (repeats only bump `last_seen_at` / `frequency_index`), scrubs injections,
   masks PII when `pipelines[pii]` is installed, and lands new postings under
   `postings/dt=.../`. It emits the `staged_postings` asset event that
   triggers `warehouse_sync`.

Trigger with `{"use_samples": true}` to read the committed sample responses
instead of the live APIs (no network needed).

Legal ingestion only (CLAUDE.md rule 2): public Greenhouse / Lever / Ashby
posting APIs. No LinkedIn, no scraping.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow.sdk import Asset, Param, Variable, dag, get_current_context, task

PG_CONN_ID = "warehouse_postgres"
S3_CONN_ID = "aws_localstack"
BUCKET = os.environ.get("S3_RAW_BUCKET", "career-coach-raw")
SAMPLES_DIR = os.environ.get("ATS_SAMPLES_DIR", "/opt/airflow/samples")
USE_SAMPLES_DEFAULT = os.environ.get("ATS_USE_SAMPLES", "false").lower() in {"1", "true", "yes"}

# Shared with warehouse_sync_dag.py: keep the URI identical.
STAGED_POSTINGS = Asset(name="staged_postings", uri=f"s3://{BUCKET}/postings")


def _pg_conn():
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return PostgresHook(postgres_conn_id=PG_CONN_ID).get_conn()


def _s3():
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    return S3Hook(aws_conn_id=S3_CONN_ID).get_conn()


@dag(
    dag_id="ats_ingestion",
    schedule="0 */6 * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    params={
        "use_samples": Param(USE_SAMPLES_DEFAULT, type="boolean",
                             description="Read committed sample API responses instead of calling the ATS APIs."),
        "limit_per_board": Param(None, type=["null", "integer"], minimum=1,
                                 description="Cap postings per board (handy for a quick test run)."),
    },
    tags=["ingestion", "p1-4"],
    doc_md=__doc__,
)
def ats_ingestion():
    @task
    def ensure_schema() -> None:
        from pipelines.warehouse import apply_schema

        conn = _pg_conn()
        try:
            apply_schema(conn)
            conn.commit()
        finally:
            conn.close()

    @task
    def list_boards() -> list[dict[str, str]]:
        from pipelines.ingest import DEFAULT_BOARDS

        configured = Variable.get("ats_boards", default=None, deserialize_json=True) or DEFAULT_BOARDS
        boards = [{"provider": b["provider"], "board": b["board"]} for b in configured]
        if not get_current_context()["params"]["use_samples"]:
            # Active boards from the company registry (seeded by P1-7's discovery DAG).
            conn = _pg_conn()
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT ats_provider, board_token FROM warehouse.dim_companies "
                        "WHERE is_active AND board_token IS NOT NULL "
                        "AND ats_provider IN ('greenhouse', 'lever', 'ashby')"
                    )
                    boards += [{"provider": p, "board": b} for p, b in cur.fetchall()]
            finally:
                conn.close()
        unique = {(b["provider"], b["board"].lower()): b for b in boards}
        return list(unique.values())

    @task(map_index_template="{{ board_label }}")
    def fetch_board(board: dict[str, str]) -> dict:
        from pipelines.ingest import fetch_and_land, now_utc

        context = get_current_context()
        context["board_label"] = f"{board['provider']}/{board['board']}"  # names the mapped task in the UI
        params = context["params"]
        result = fetch_and_land(
            _s3(), BUCKET, board["provider"], board["board"], now_utc(),
            samples_dir=SAMPLES_DIR if params["use_samples"] else None,
            limit=params["limit_per_board"],
        )
        return result.to_dict()

    @task(outlets=[STAGED_POSTINGS])
    def stage_postings(fetches: list[dict]) -> dict:
        from pipelines.ingest import BoardFetch, load_masker, now_utc, stage_new_postings

        context = get_current_context()
        results = [BoardFetch(**f) for f in fetches]
        if results and all(r.error for r in results):
            raise RuntimeError(f"Every board failed: {[r.error for r in results]}")
        conn = _pg_conn()
        try:
            summary = stage_new_postings(
                conn, _s3(), BUCKET, results, now_utc(),
                masker=load_masker(), limit=context["params"]["limit_per_board"],
            )
        finally:
            conn.close()
        # Emitted on every run: warehouse_sync also refreshes last_seen / frequency for duplicates.
        context["outlet_events"][STAGED_POSTINGS].extra = {
            "keys": [summary.postings_key] if summary.postings_key else [],
            "new": summary.new,
            "duplicates": summary.duplicates,
        }
        return summary.to_dict()

    boards = list_boards()
    ensure_schema() >> boards
    stage_postings(fetch_board.expand(board=boards))


ats_ingestion()
