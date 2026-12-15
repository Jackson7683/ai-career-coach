"""Precision benchmark for hybrid search on 10 sample JDs (P1-6 AC).

Runs the 40 requirement clauses of `evals/retrieval_bench/sample_jds.json`
against 60 sample resume bullets through BM25, dense, hybrid (RRF k=60) and,
with `--rerank`, hybrid reordered by bge-reranker-large (plus a threshold sweep).
Exits non-zero when the final pipeline's mean precision@3 is under the gate.

    uv run python scripts/bench_hybrid_search.py                  # offline: hashing embedder, no reranker
    uv run python scripts/bench_hybrid_search.py --store pg       # same, on the Docker stack's pgvector

Real models (Jie's Mac): put GEMINI_API_KEY (or GOOGLE_API_KEY) in .env or
.env.local; the script loads both. Then
    uv run python scripts/bench_hybrid_search.py                  # gemini-embedding-2, no reranker
    uv sync --all-packages --all-extras                           # for --rerank only
    uv run python scripts/download_reranker.py                    # ~2.3 GB, once
    uv run python scripts/bench_hybrid_search.py --rerank         # + bge-reranker-large
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import uuid

from evals.retrieval_bench import (
    offline_store, per_jd, rerank_score_stats, run_benchmark, summarize, threshold_sweep,
)
from api.retrieval import HybridConfig, reranker_from_env, threshold_from_env
from pipelines.envfile import load_env_files
from pipelines.vectors import HashingEmbedder, PgVectorStore, embedder_from_env
from pipelines.vectors.embedding import gemini_api_key


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--gate", type=float, default=0.80, help="minimum mean precision@3 of the final pipeline")
    ap.add_argument("--store", choices=("memory", "pg"), default="memory")
    ap.add_argument("--no-rerank", action="store_true")
    ap.add_argument("--query-template", help='reranker query template, e.g. "Does this resume bullet show: {query}?"')
    ap.add_argument("--rerank", action="store_true", help="also run the bge reranker (same as RERANKER_PROVIDER=bge)")
    ap.add_argument("--threshold", type=float, default=None,
                    help="reranker cut-off (default: RERANKER_THRESHOLD, else none)")
    ap.add_argument("--by-type", action="store_true", help="also break metrics down by clause type")
    ap.add_argument("--json", help="write the summary to this file")
    ap.add_argument("--dsn", default=os.environ.get(
        "WAREHOUSE_TEST_DSN", "postgresql://coach:coach_local_pw@localhost:5432/career_coach"))
    args = ap.parse_args()

    load_env_files()  # .env then .env.local; shell variables win
    embedder = embedder_from_env()
    if args.rerank:
        os.environ["RERANKER_PROVIDER"] = "bge"
    reranker = None if args.no_rerank else reranker_from_env()
    threshold = args.threshold if args.threshold is not None else threshold_from_env()
    if reranker is not None and args.query_template:
        reranker.query_template = args.query_template
    print(f"embedder: {embedder.model} ({embedder.dimensions} dims); "
          f"reranker: {reranker.name if reranker else 'none'}; store: {args.store}")
    if getattr(reranker, "query_template", "{query}") != "{query}":
        print(f"reranker query template: {reranker.query_template!r}")
    if isinstance(embedder, HashingEmbedder):
        why = "EMBEDDING_PROVIDER=hashing is set" if gemini_api_key() else \
            "neither GEMINI_API_KEY nor GOOGLE_API_KEY is in the environment"
        print(f"WARNING: using the offline hashing embedder, not Gemini ({why}). "
              "Put GEMINI_API_KEY or GOOGLE_API_KEY in .env or .env.local.")

    conn = admin = dbname = None
    if args.store == "pg":
        import psycopg
        admin = psycopg.connect(args.dsn, autocommit=True)
        dbname = f"bench_hybrid_{uuid.uuid4().hex[:8]}"
        admin.execute(f"CREATE DATABASE {dbname}")
        conn = psycopg.connect(psycopg.conninfo.make_conninfo(args.dsn, dbname=dbname))
        store = PgVectorStore(conn, embedder.model, embedder.dimensions)
        store.ensure_schema()
    else:
        store = offline_store(embedder)
    try:
        t0 = time.perf_counter()
        results = run_benchmark(store, embedder, reranker, config=HybridConfig(threshold=threshold))
        elapsed = time.perf_counter() - t0
    finally:
        if conn is not None:
            conn.close()
            admin.execute(f"DROP DATABASE {dbname} WITH (FORCE)")
            admin.close()

    summary = summarize(results, by_type=args.by_type)
    cols = ("precision@3", "mrr", "recall@5", "precision", "empty")
    print(f"\n{'pipeline':<28}" + "".join(f"{c:>13}" for c in cols))
    for name, row in summary.items():
        print(f"{name:<28}" + "".join(f"{row[c]:>13.3f}" if c in row else f"{'':>13}" for c in cols))

    if reranker:
        print("\nreranker score distribution in the top-25 pool:")
        for name, st in rerank_score_stats(results).items():
            print(f"  {name:<9} n={st['n']:<4} p10={st['p10']:.3f} median={st['median']:.3f} "
                  f"p90={st['p90']:.3f} max={st['max']:.3f}")
        print("\nthreshold sweep (hybrid+rerank):")
        print(f"  {'threshold':>9}{'precision@3':>13}{'precision':>11}{'recall@5':>10}{'empty':>7}")
        for t, row in threshold_sweep(results, (0.0, 0.001, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.3, 0.5, 0.7)).items():
            print(f"  {t:>9.3f}{row['precision@3']:>13.3f}{row['precision']:>11.3f}{row['recall@5']:>10.3f}"
                  f"{row['empty']:>7}")

    final = "hybrid+rerank" if reranker else "hybrid"
    print(f"\nprecision@3 per JD ({final}):")
    for jd, p in per_jd(results, final).items():
        print(f"  {jd}  {p:.3f}")
    misses = [r for r in results if not set(r.ranked[final][:3]) & set(r.relevant)]
    if misses:
        print(f"\nclauses with no relevant bullet in the {final} top 3:")
        for r in misses:
            print(f"  {r.jd_id} [{r.type}] {r.clause!r}: want {r.relevant}, got {r.ranked[final][:3]}")

    score = summary[final]["precision@3"]
    ok = score >= args.gate
    print(f"\n{len(results)} queries in {elapsed:.1f}s. Gate: {final} precision@3 {score:.3f} "
          f"{'>=' if ok else '<'} {args.gate:.2f} -> {'PASS' if ok else 'FAIL'}")
    if args.json:
        with open(args.json, "w", encoding="utf-8") as f:
            json.dump({"embedder": embedder.model, "reranker": reranker.name if reranker else None,
                       "gate": args.gate, "pass": ok, "summary": summary}, f, indent=2)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
