"""Vector stores with a Pinecone-shaped interface.

`VectorStore` mirrors the Pinecone index calls we use (`upsert`, `query`,
`fetch`, `delete`, `list` by id prefix, all per namespace), so production can
swap `PgVectorStore` for a Pinecone adapter without touching callers.

A store is bound to one embedding model: vectors from different models are
never compared. `PgVectorStore` keeps every model in one table, keyed by
(namespace, model, id), and filters on the model.

Metadata filters use Pinecone's syntax: `{"field": value}`, `{"field": {"$eq":
v}}`, `$ne`, `$in`, `$nin`, and `{"$and": [...]}` / `{"$or": [...]}`.

This table is operational, not part of the Redshift warehouse, so it uses
Postgres features (pgvector, JSONB, ON CONFLICT) freely.
"""

from __future__ import annotations

import json
import math
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Protocol

Metadata = dict[str, Any]


@dataclass(frozen=True)
class VectorRecord:
    id: str
    values: list[float]
    metadata: Metadata = field(default_factory=dict)


@dataclass(frozen=True)
class Match:
    id: str
    score: float  # cosine similarity, 1.0 = same direction
    metadata: Metadata = field(default_factory=dict)


class VectorStore(Protocol):
    model: str
    dimensions: int

    def upsert(self, vectors: Sequence[VectorRecord], namespace: str) -> int: ...

    def query(self, vector: Sequence[float], top_k: int, namespace: str,
              filter: Mapping[str, Any] | None = None) -> list[Match]: ...

    def fetch(self, ids: Sequence[str], namespace: str) -> dict[str, VectorRecord]: ...

    def delete(self, ids: Sequence[str], namespace: str) -> int: ...

    def list(self, prefix: str, namespace: str) -> list[str]: ...

    def scan(self, namespace: str, filter: Mapping[str, Any] | None = None) -> list[tuple[str, Metadata]]:
        """Every (id, metadata) in the namespace that matches `filter`, without vectors.

        Feeds the sparse (BM25) index in `api.retrieval` (apps/api), which needs the chunk
        texts stored in metadata. A Pinecone adapter would page through `list` + `fetch`.
        """
        ...


# --- filters ----------------------------------------------------------------------

def _matches(meta: Mapping[str, Any], flt: Mapping[str, Any]) -> bool:
    for key, cond in flt.items():
        if key == "$and":
            if not all(_matches(meta, f) for f in cond):
                return False
            continue
        if key == "$or":
            if not any(_matches(meta, f) for f in cond):
                return False
            continue
        ops = cond if isinstance(cond, Mapping) else {"$eq": cond}
        value = meta.get(key)
        present = key in meta
        for op, arg in ops.items():
            if op == "$eq":
                ok = present and value == arg
            elif op == "$ne":
                ok = value != arg
            elif op == "$in":
                ok = present and value in arg
            elif op == "$nin":
                ok = value not in arg
            else:
                raise ValueError(f"Unsupported filter operator {op!r}")
            if not ok:
                return False
    return True


_FIELD_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,63}$")


def filter_sql(flt: Mapping[str, Any] | None, column: str = "metadata") -> tuple[str, list[Any]]:
    """Translate a Pinecone-style filter into a JSONB predicate (typed via `@>` containment)."""
    if not flt:
        return "TRUE", []
    parts: list[str] = []
    params: list[Any] = []
    for key, cond in flt.items():
        if key in ("$and", "$or"):
            subs = [filter_sql(f, column) for f in cond]
            if not subs:
                parts.append("TRUE" if key == "$and" else "FALSE")
                continue
            parts.append("(" + (" AND " if key == "$and" else " OR ").join(s for s, _ in subs) + ")")
            for _, p in subs:
                params += p
            continue
        if not _FIELD_RE.match(key):
            raise ValueError(f"Bad metadata field name {key!r}")
        ops = cond if isinstance(cond, Mapping) else {"$eq": cond}
        for op, arg in ops.items():
            if op in ("$eq", "$ne"):
                values = [arg]
            elif op in ("$in", "$nin"):
                values = list(arg)
            else:
                raise ValueError(f"Unsupported filter operator {op!r}")
            if not values:
                parts.append("FALSE" if op == "$in" else "TRUE")
                continue
            contains = " OR ".join([f"{column} @> %s::jsonb"] * len(values))
            params += [json.dumps({key: v}) for v in values]
            parts.append(f"({contains})" if op in ("$eq", "$in") else f"NOT ({contains})")
    return " AND ".join(parts), params


# --- in-memory --------------------------------------------------------------------

def cosine(a: Sequence[float], b: Sequence[float]) -> float:
    dot = sum(x * y for x, y in zip(a, b, strict=True))
    na = math.sqrt(sum(x * x for x in a))
    nb = math.sqrt(sum(y * y for y in b))
    return dot / (na * nb) if na and nb else 0.0


class InMemoryVectorStore:
    """Exact brute-force search. For tests and small local experiments."""

    def __init__(self, model: str, dimensions: int) -> None:
        self.model = model
        self.dimensions = dimensions
        self._data: dict[str, dict[str, VectorRecord]] = {}

    def _check(self, values: Sequence[float]) -> None:
        if len(values) != self.dimensions:
            raise ValueError(f"Expected {self.dimensions} dimensions, got {len(values)}")

    def upsert(self, vectors: Sequence[VectorRecord], namespace: str) -> int:
        ns = self._data.setdefault(namespace, {})
        for v in vectors:
            self._check(v.values)
            ns[v.id] = VectorRecord(v.id, list(v.values), dict(v.metadata))
        return len(vectors)

    def query(self, vector: Sequence[float], top_k: int, namespace: str,
              filter: Mapping[str, Any] | None = None) -> list[Match]:
        self._check(vector)
        hits = [Match(r.id, cosine(vector, r.values), dict(r.metadata))
                for r in self._data.get(namespace, {}).values() if not filter or _matches(r.metadata, filter)]
        hits.sort(key=lambda m: (-m.score, m.id))
        return hits[:top_k]

    def fetch(self, ids: Sequence[str], namespace: str) -> dict[str, VectorRecord]:
        ns = self._data.get(namespace, {})
        return {i: ns[i] for i in ids if i in ns}

    def delete(self, ids: Sequence[str], namespace: str) -> int:
        ns = self._data.get(namespace, {})
        return sum(ns.pop(i, None) is not None for i in ids)

    def list(self, prefix: str, namespace: str) -> list[str]:
        return sorted(i for i in self._data.get(namespace, {}) if i.startswith(prefix))

    def scan(self, namespace: str, filter: Mapping[str, Any] | None = None) -> list[tuple[str, Metadata]]:
        return [(r.id, dict(r.metadata)) for r in sorted(self._data.get(namespace, {}).values(), key=lambda r: r.id)
                if not filter or _matches(r.metadata, filter)]


# --- pgvector ---------------------------------------------------------------------

_TABLE_RE = re.compile(r"^[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*$")


def vector_literal(values: Iterable[float]) -> str:
    return "[" + ",".join(f"{float(v):.7g}" for v in values) + "]"


def _parse_vector(text: str) -> list[float]:
    return [float(x) for x in text.strip("[]").split(",") if x]


def _like_escape(prefix: str) -> str:
    return prefix.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


class PgVectorStore:
    """pgvector table with an HNSW cosine index.

    Works with any DB-API 2 connection using the `%s` paramstyle (psycopg 3,
    psycopg2 / Airflow `PostgresHook`). Vectors travel as text literals cast to
    `vector`, so no driver adapter is needed. Nothing here commits; the caller
    owns the transaction.
    """

    def __init__(self, conn: Any, model: str, dimensions: int = 1536, *,
                 table: str = "vectors.chunk_embeddings", ef_search: int = 64) -> None:
        if not _TABLE_RE.match(table):
            raise ValueError(f"Bad table name {table!r}")
        if dimensions > 2000:
            raise ValueError("pgvector HNSW indexes `vector` up to 2000 dimensions")
        self.conn = conn
        self.model = model
        self.dimensions = dimensions
        self.table = table
        self.ef_search = ef_search

    def ensure_schema(self) -> None:
        """Create the extension, table and indexes if missing. Idempotent."""
        schema, name = self.table.split(".")
        with self.conn.cursor() as cur:
            cur.execute("CREATE EXTENSION IF NOT EXISTS vector")
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
            cur.execute(f"""
                CREATE TABLE IF NOT EXISTS {self.table} (
                    namespace    VARCHAR(64)  NOT NULL,
                    model        VARCHAR(128) NOT NULL,
                    id           VARCHAR(160) NOT NULL,
                    metadata     JSONB        NOT NULL DEFAULT '{{}}'::jsonb,
                    embedding    vector({self.dimensions}) NOT NULL,
                    updated_at   TIMESTAMPTZ  NOT NULL DEFAULT now(),
                    PRIMARY KEY (namespace, model, id)
                )""")
            cur.execute(f"CREATE INDEX IF NOT EXISTS {name}_hnsw ON {self.table} "
                        "USING hnsw (embedding vector_cosine_ops)")
            cur.execute(f"CREATE INDEX IF NOT EXISTS {name}_metadata ON {self.table} USING gin (metadata)")
            cur.execute("""
                SELECT format_type(atttypid, atttypmod) FROM pg_attribute
                WHERE attrelid = %s::regclass AND attname = 'embedding'""", (self.table,))
            found = cur.fetchone()[0]
        if found != f"vector({self.dimensions})":
            raise ValueError(f"{self.table}.embedding is {found}, store expects vector({self.dimensions})")

    def _check(self, values: Sequence[float]) -> None:
        if len(values) != self.dimensions:
            raise ValueError(f"Expected {self.dimensions} dimensions, got {len(values)}")

    def upsert(self, vectors: Sequence[VectorRecord], namespace: str) -> int:
        if not vectors:
            return 0
        rows = []
        for v in vectors:
            self._check(v.values)
            rows.append((namespace, self.model, v.id, json.dumps(v.metadata), vector_literal(v.values)))
        with self.conn.cursor() as cur:
            cur.executemany(
                f"INSERT INTO {self.table} (namespace, model, id, metadata, embedding) "
                "VALUES (%s, %s, %s, %s::jsonb, %s::vector) "
                "ON CONFLICT (namespace, model, id) DO UPDATE SET metadata = EXCLUDED.metadata, "
                "embedding = EXCLUDED.embedding, updated_at = now()",
                rows,
            )
        return len(rows)

    def query(self, vector: Sequence[float], top_k: int, namespace: str,
              filter: Mapping[str, Any] | None = None) -> list[Match]:
        self._check(vector)
        where, params = filter_sql(filter)
        q = vector_literal(vector)
        with self.conn.cursor() as cur:
            # ef_search must cover top_k; iterative scans keep filtered HNSW queries
            # from returning fewer than top_k rows (pgvector >= 0.8; ignored before).
            cur.execute("SELECT set_config('hnsw.ef_search', %s, true), "
                        "set_config('hnsw.iterative_scan', 'relaxed_order', true)",
                        (str(min(max(self.ef_search, top_k), 1000)),))
            cur.execute(
                f"SELECT id, metadata, embedding <=> %s::vector AS distance FROM {self.table} "
                f"WHERE namespace = %s AND model = %s AND {where} "
                "ORDER BY distance LIMIT %s",
                [q, namespace, self.model, *params, top_k],
            )
            rows = cur.fetchall()
        out = []
        for id_, meta, dist in rows:
            meta = json.loads(meta) if isinstance(meta, str) else meta
            out.append(Match(id_, 1.0 - float(dist), meta))
        out.sort(key=lambda m: (-m.score, m.id))  # relaxed_order may return rows slightly out of order
        return out

    def fetch(self, ids: Sequence[str], namespace: str) -> dict[str, VectorRecord]:
        if not ids:
            return {}
        with self.conn.cursor() as cur:
            cur.execute(
                f"SELECT id, metadata, embedding::text FROM {self.table} "
                "WHERE namespace = %s AND model = %s AND id = ANY(%s)",
                (namespace, self.model, list(ids)),
            )
            rows = cur.fetchall()
        return {
            i: VectorRecord(i, _parse_vector(e), json.loads(m) if isinstance(m, str) else m)
            for i, m, e in rows
        }

    def delete(self, ids: Sequence[str], namespace: str) -> int:
        if not ids:
            return 0
        with self.conn.cursor() as cur:
            cur.execute(f"DELETE FROM {self.table} WHERE namespace = %s AND model = %s AND id = ANY(%s)",
                        (namespace, self.model, list(ids)))
            return cur.rowcount

    def list(self, prefix: str, namespace: str) -> list[str]:
        with self.conn.cursor() as cur:
            cur.execute(
                f"SELECT id FROM {self.table} WHERE namespace = %s AND model = %s AND id LIKE %s "
                "ORDER BY id",
                (namespace, self.model, _like_escape(prefix) + "%"),
            )
            return [r[0] for r in cur.fetchall()]

    def scan(self, namespace: str, filter: Mapping[str, Any] | None = None) -> list[tuple[str, Metadata]]:
        where, params = filter_sql(filter)
        with self.conn.cursor() as cur:
            cur.execute(
                f"SELECT id, metadata FROM {self.table} WHERE namespace = %s AND model = %s AND {where} ORDER BY id",
                [namespace, self.model, *params],
            )
            rows = cur.fetchall()
        return [(i, json.loads(m) if isinstance(m, str) else m) for i, m in rows]

    def count(self, namespace: str | None = None) -> int:
        with self.conn.cursor() as cur:
            if namespace is None:
                cur.execute(f"SELECT count(*) FROM {self.table} WHERE model = %s", (self.model,))
            else:
                cur.execute(f"SELECT count(*) FROM {self.table} WHERE namespace = %s AND model = %s",
                            (namespace, self.model))
            return cur.fetchone()[0]
