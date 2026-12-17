"""Repo-wide pytest setup.

pytest's importlib mode names test modules after their path (`pipelines.tests.test_x`)
and registers a placeholder `pipelines` module for the folder when the real package
isn't imported yet, which hides `pipelines.transform`. Importing the workspace
packages first keeps the real ones in `sys.modules`, so single test files run too.
It also holds the shared `pg_conn` fixture.
"""

import os
import uuid

import pytest

import job_fetcher  # noqa: F401
import pipelines.transform  # noqa: F401
import api.retrieval  # noqa: F401
import evals  # noqa: F401
import resume_parser  # noqa: F401
import ats_scorer  # noqa: F401


# --- Postgres -------------------------------------------------------------------
# Warehouse tests need a Postgres 15+ server (MERGE). They use the Docker stack's
# Postgres by default and skip when it isn't running:
#   npm run stack:up        # or: docker compose -f infra/docker-compose.yml up -d postgres
# Override with WAREHOUSE_TEST_DSN. Each test gets a throwaway database.

DEFAULT_TEST_DSN = "postgresql://coach:coach_local_pw@localhost:5432/career_coach"


@pytest.fixture
def pg_conn():
    psycopg = pytest.importorskip("psycopg")
    dsn = os.environ.get("WAREHOUSE_TEST_DSN", DEFAULT_TEST_DSN)
    try:
        admin = psycopg.connect(dsn, autocommit=True, connect_timeout=3)
    except psycopg.OperationalError as exc:
        pytest.skip(f"Postgres not reachable at {dsn}: {exc}")
    name = f"pipelines_test_{uuid.uuid4().hex[:12]}"
    admin.execute(f"CREATE DATABASE {name}")
    conn = psycopg.connect(psycopg.conninfo.make_conninfo(dsn, dbname=name))
    try:
        yield conn
    finally:
        conn.close()
        admin.execute(f"DROP DATABASE {name} WITH (FORCE)")
        admin.close()
