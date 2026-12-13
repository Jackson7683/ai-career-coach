"""Fixtures shared by the pipelines tests."""

import io

import pytest


class FakeS3:
    """In-memory stand-in for the boto3 S3 calls `pipelines.lake` makes."""

    def __init__(self, page_size: int = 1000) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}
        self.page_size = page_size
        self.fail_puts = False

    def put_object(self, *, Bucket, Key, Body, **kwargs):
        if self.fail_puts:
            raise OSError("S3 is down")
        self.objects[(Bucket, Key)] = Body

    def get_object(self, *, Bucket, Key, **kwargs):
        return {"Body": io.BytesIO(self.objects[(Bucket, Key)])}

    def list_objects_v2(self, *, Bucket, Prefix, ContinuationToken=None, **kwargs):
        keys = sorted(k for b, k in self.objects if b == Bucket and k.startswith(Prefix))
        start = int(ContinuationToken or 0)
        page = keys[start:start + self.page_size]
        more = start + self.page_size < len(keys)
        out = {"Contents": [{"Key": k} for k in page], "IsTruncated": more}
        if more:
            out["NextContinuationToken"] = str(start + self.page_size)
        return out


@pytest.fixture
def fake_s3() -> FakeS3:
    return FakeS3()


# --- Postgres -------------------------------------------------------------------
# Warehouse tests need a Postgres 15+ server (MERGE). They use the Docker stack's
# Postgres by default and skip when it isn't running:
#   npm run stack:up        # or: docker compose -f infra/docker-compose.yml up -d postgres
# Override with WAREHOUSE_TEST_DSN. Each test gets a throwaway database.

import os
import uuid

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
