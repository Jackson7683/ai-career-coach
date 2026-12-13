"""Benchmark top-K cosine queries on the local pgvector (P1-5 AC: < 50 ms).

Loads N random unit vectors (1536 dims) into a throwaway database on the Docker
stack's Postgres, builds the HNSW index, then times top-K queries with and
without a metadata filter and checks recall against exact search.

    npm run stack:up
    uv run python scripts/bench_pgvector.py --rows 20000
"""

from __future__ import annotations

import argparse
import math
import os
import random
import statistics
import time
import uuid

import psycopg

from pipelines.vectors import PgVectorStore, VectorRecord
from pipelines.vectors.store import vector_literal


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=20000)
    ap.add_argument("--queries", type=int, default=200)
    ap.add_argument("--top-k", type=int, default=10)
    ap.add_argument("--dims", type=int, default=1536)
    ap.add_argument("--topics", type=int, default=400, help="cluster centers the vectors are drawn around")
    ap.add_argument("--spread", type=float, default=1.0, help="noise norm around a center (1.0 ~ cos 0.7)")
    ap.add_argument("--ef-search", type=int, default=64)
    ap.add_argument("--dsn", default=os.environ.get(
        "WAREHOUSE_TEST_DSN", "postgresql://coach:coach_local_pw@localhost:5432/career_coach"))
    args = ap.parse_args()

    rng = random.Random(42)

    def normalize(v: list[float]) -> list[float]:
        s = math.sqrt(sum(x * x for x in v))
        return [x / s for x in v]

    # Real embeddings cluster by topic; uniform random vectors are a worst case for
    # any ANN index (every point is almost equally far away), so sample around
    # topic centers instead.
    centers = [normalize([rng.gauss(0, 1) for _ in range(args.dims)]) for _ in range(args.topics)]

    def unit() -> list[float]:
        c = rng.choice(centers)
        return normalize([x + rng.gauss(0, args.spread / math.sqrt(args.dims)) for x in c])

    db = f"bench_{uuid.uuid4().hex[:10]}"
    admin = psycopg.connect(args.dsn, autocommit=True)
    admin.execute(f"CREATE DATABASE {db}")
    conn = psycopg.connect(psycopg.conninfo.make_conninfo(args.dsn, dbname=db))
    try:
        store = PgVectorStore(conn, "bench", args.dims, ef_search=args.ef_search)
        store.ensure_schema()
        t = time.perf_counter()
        with conn.cursor() as cur:  # bulk load first, index after: much faster than per-row HNSW inserts
            cur.execute("DROP INDEX vectors.chunk_embeddings_hnsw")
            cur.execute("SET maintenance_work_mem = '512MB'")
        for start in range(0, args.rows, 1000):
            store.upsert([VectorRecord(f"d{i // 20}#{i:07d}", unit(), {"doc_id": f"d{i // 20}", "bucket": i % 10})
                          for i in range(start, min(start + 1000, args.rows))], "bench")
            conn.commit()
        store.ensure_schema()  # rebuilds the HNSW index over the loaded rows
        conn.execute("ANALYZE vectors.chunk_embeddings")
        conn.commit()
        print(f"loaded {args.rows} x {args.dims}d and built HNSW in {time.perf_counter() - t:.1f}s "
              f"(ef_search {args.ef_search})")

        queries = [unit() for _ in range(args.queries)]
        for label, flt in (("no filter", None), ("filter bucket=3 (10%)", {"bucket": 3})):
            store.query(queries[0], args.top_k, "bench", flt)
            ms, recall = [], []
            for q in queries:
                t = time.perf_counter()
                hits = store.query(q, args.top_k, "bench", flt)
                ms.append((time.perf_counter() - t) * 1000)
                if len(recall) < 20:  # exact search for recall, skipping the index
                    with conn.cursor() as cur:
                        cur.execute("SET LOCAL enable_indexscan = off")
                        where = "AND metadata @> '{\"bucket\": 3}'" if flt else ""
                        cur.execute(f"SELECT id FROM vectors.chunk_embeddings WHERE namespace = 'bench' {where} "
                                    "ORDER BY embedding <=> %s::vector LIMIT %s", (vector_literal(q), args.top_k))
                        exact = {r[0] for r in cur.fetchall()}
                    conn.rollback()
                    recall.append(len(exact & {h.id for h in hits}) / args.top_k)
            q = statistics.quantiles(ms, n=100)
            print(f"{label:>22}: top-{args.top_k} p50 {q[49]:.1f} ms, p95 {q[94]:.1f} ms, "
                  f"max {max(ms):.1f} ms, recall@{args.top_k} {statistics.mean(recall):.2f}")
    finally:
        conn.close()
        admin.execute(f"DROP DATABASE {db} WITH (FORCE)")
        admin.close()


if __name__ == "__main__":
    main()
