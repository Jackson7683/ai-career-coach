"""Warehouse sync: staged postings in S3 -> Postgres star schema (Redshift-compatible).

Runs whenever `ats_ingestion` emits a `staged_postings` asset event. For each
staged JSONL file it derives `work_mode`, `seniority_level`, `industry_sector`
and seed-taxonomy skills (`pipelines.transform.enrich`), then MERGEs into
`warehouse.dim_companies`, `dim_skills`, `fact_job_postings` and
`bridge_job_skills`. Re-loading a file is idempotent. Afterwards it copies
dedup counters (`last_seen_at`, `frequency_index`) onto the fact and runs the
data-quality checks that stand in for CHECK constraints.

Manual runs: `{"keys": ["postings/dt=.../....jsonl"]}` loads specific files;
`{"reload_all": true}` reloads every staged file in the bucket.

It also indexes each posting's requirement chunks in pgvector (P1-5,
`pipelines.vectors`): chunks whose text didn't change are not re-embedded. The
embedder comes from `EMBEDDING_PROVIDER` (`gemini` needs `GEMINI_API_KEY`;
`hashing` is an offline stand-in). Unset: Gemini if a key is set, else hashing.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow.sdk import Asset, Param, dag, get_current_context, task

PG_CONN_ID = "warehouse_postgres"
S3_CONN_ID = "aws_localstack"
BUCKET = os.environ.get("S3_RAW_BUCKET", "career-coach-raw")

# Shared with ats_ingestion_dag.py: keep the URI identical.
STAGED_POSTINGS = Asset(name="staged_postings", uri=f"s3://{BUCKET}/postings")


def _pg_conn():
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return PostgresHook(postgres_conn_id=PG_CONN_ID).get_conn()


def _s3():
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    return S3Hook(aws_conn_id=S3_CONN_ID).get_conn()


@dag(
    dag_id="warehouse_sync",
    schedule=[STAGED_POSTINGS],
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    params={
        "keys": Param([], type="array", description="Staged postings files to load (manual runs)."),
        "reload_all": Param(False, type="boolean", description="Reload every staged postings file."),
    },
    tags=["warehouse", "p1-4", "p1-5"],
    doc_md=__doc__,
)
def warehouse_sync():
    @task
    def resolve_keys() -> list[str]:
        from pipelines import lake

        context = get_current_context()
        keys: list[str] = list(context["params"]["keys"])
        for events in (context.get("triggering_asset_events") or {}).values():
            for event in events:
                keys += (event.extra or {}).get("keys", [])
        if context["params"]["reload_all"]:
            keys += sorted(lake.list_keys(_s3(), BUCKET, f"{lake.POSTINGS_PREFIX}/"))
        return list(dict.fromkeys(keys))

    @task
    def load(keys: list[str]) -> dict:
        from pipelines import lake
        from pipelines.warehouse import apply_schema, load_postings, refresh_seen_metadata

        s3 = _s3()
        totals = {"files": 0, "postings": 0, "companies": 0, "skills": 0, "bridge_rows": 0}
        conn = _pg_conn()
        try:
            apply_schema(conn)
            for key in keys:
                stats = load_postings(conn, lake.read_staged(s3, BUCKET, key), key)
                totals["files"] += 1
                totals["postings"] += stats.postings
                totals["companies"] += stats.companies
                totals["skills"] += stats.skills
                totals["bridge_rows"] += stats.bridge_rows
            totals["seen_refreshed"] = refresh_seen_metadata(conn)
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
        finally:
            conn.close()
        return totals

    @task
    def validate() -> dict:
        from dataclasses import asdict

        from pipelines.warehouse import check_warehouse

        conn = _pg_conn()
        try:
            check = check_warehouse(conn)
        finally:
            conn.close()
        if not check.ok:
            raise ValueError(f"Warehouse checks failed: {check}")
        return asdict(check)

    @task
    def index_vectors(keys: list[str]) -> dict:
        from dataclasses import asdict

        from pipelines import lake
        from pipelines.vectors import IndexStats, PgVectorStore, embedder_from_env, index_postings

        embedder = embedder_from_env()
        s3 = _s3()
        totals = IndexStats()
        conn = _pg_conn()
        try:
            store = PgVectorStore(conn, embedder.model, embedder.dimensions)
            store.ensure_schema()
            for key in keys:
                totals += index_postings(store, embedder, lake.read_staged(s3, BUCKET, key))
                conn.commit()  # one file at a time, so a failure keeps finished files' embeddings
        except BaseException:
            conn.rollback()
            raise
        finally:
            conn.close()
        return {"model": embedder.model, **asdict(totals)}

    keys = resolve_keys()
    loaded = load(keys)
    loaded >> validate()
    loaded >> index_vectors(keys)


warehouse_sync()
