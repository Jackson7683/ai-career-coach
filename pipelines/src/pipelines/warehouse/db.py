"""DB-API helpers shared by the warehouse loader and the dedup store.

Works with any DB-API 2 connection that uses the `%s` paramstyle: psycopg2
(Airflow's `PostgresHook`), psycopg 3 (tests, local scripts) and
redshift_connector. Functions here never commit; the caller owns the
transaction.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Iterable, Sequence
from datetime import UTC, datetime
from importlib import resources
from typing import Any

_WS_RE = re.compile(r"\s+")
_COMPANY_SUFFIX_RE = re.compile(
    r"[,\s]+(?:inc|incorporated|llc|ltd|limited|corp|corporation|co|gmbh|plc|s\.?a|ag|bv)\.?$", re.I
)


def schema_sql() -> str:
    return resources.files("pipelines.warehouse").joinpath("schema.sql").read_text("utf-8")


def _statements(sql: str) -> list[str]:
    no_comments = "\n".join(line.split("--", 1)[0] for line in sql.splitlines())
    return [s.strip() for s in no_comments.split(";") if s.strip()]


def apply_schema(conn: Any) -> None:
    """Create the warehouse and ops schemas and tables if they don't exist. Idempotent."""
    with conn.cursor() as cur:
        for stmt in _statements(schema_sql()):
            cur.execute(stmt)


def sha_key(*parts: str) -> str:
    return hashlib.sha256("\x1f".join(parts).encode("utf-8")).hexdigest()


def normalize_company(name: str) -> str:
    n = _WS_RE.sub(" ", name).strip().lower()
    return _COMPANY_SUFFIX_RE.sub("", n).strip() or n


def company_key(name: str) -> str:
    return sha_key("company", normalize_company(name))


def skill_key(name: str) -> str:
    return sha_key("skill", name.strip().lower())


def utc_naive(dt: datetime | None) -> datetime | None:
    """TIMESTAMP columns hold UTC without a zone; bind values that way on every driver."""
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt
    return dt.astimezone(UTC).replace(tzinfo=None)


def as_utc(dt: datetime | None) -> datetime | None:
    """Read back a TIMESTAMP column as an aware UTC datetime."""
    if dt is None:
        return None
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)


def create_staging(cur: Any, name: str, like: str) -> None:
    cur.execute(f"DROP TABLE IF EXISTS {name}")
    cur.execute(f"CREATE TEMP TABLE {name} (LIKE {like})")


def insert_rows(cur: Any, table: str, columns: Sequence[str], rows: Iterable[Sequence[Any]]) -> int:
    rows = list(rows)
    if not rows:
        return 0
    placeholders = ", ".join(["%s"] * len(columns))
    cur.executemany(f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({placeholders})", rows)
    return len(rows)


def merge_sql(target: str, staging: str, keys: Sequence[str], columns: Sequence[str],
              update: dict[str, str] | None = None) -> str:
    """MERGE staging into target (Postgres 15+ and Redshift).

    `update` maps a column to its SET expression (`t` is the target, `s` the
    staging row); columns not in it are overwritten with `s.<col>`. Key
    columns are never updated.
    """
    update = update or {}
    on = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    sets = ", ".join(f"{c} = {update.get(c, f's.{c}')}" for c in columns if c not in keys)
    cols = ", ".join(columns)
    vals = ", ".join(f"s.{c}" for c in columns)
    return (
        f"MERGE INTO {target} AS t USING {staging} AS s ON {on} "
        f"WHEN MATCHED THEN UPDATE SET {sets} "
        f"WHEN NOT MATCHED THEN INSERT ({cols}) VALUES ({vals})"
    )
