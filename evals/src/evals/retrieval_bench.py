"""P1-6 precision benchmark for hybrid search over 10 sample JDs.

Each requirement clause of the 10 JDs in `retrieval_bench/sample_jds.json` is
a query against the pooled resume bullets of 6 sample candidates (60 bullets,
tech and non-tech). Four pipelines are scored on the same queries:

- `bm25`: sparse channel alone
- `dense`: dense channel alone (whatever embedder is configured)
- `hybrid`: both, fused with RRF (k=60)
- `hybrid+rerank`: hybrid reordered by the cross-encoder (optionally dropping candidates under a threshold)

Metrics per query, averaged over all 40 clauses:

- `precision@3`: relevant bullets in the top 3, divided by min(3, number of
  relevant bullets), so a clause with one right answer can still score 1.0
- `mrr`: 1 / rank of the first relevant bullet (0 if none in the top 10)
- `recall@5`
- for `hybrid+rerank` also `precision` (share of returned bullets that are
  relevant, after any threshold) and `empty` (clauses where nothing passed it)

    uv run python scripts/bench_hybrid_search.py            # embedder/reranker from env
"""

from __future__ import annotations

import json
import statistics
from collections.abc import Sequence
import math
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

from api.retrieval import HybridConfig, HybridSearcher, Reranker
from pipelines.vectors import ChunkKind, Embedder, InMemoryVectorStore, ResumeBullet, VectorStore, index_resume

DATASET = Path(__file__).resolve().parents[2] / "retrieval_bench" / "sample_jds.json"
PIPELINES = ("bm25", "dense", "hybrid", "hybrid+rerank")


def load_dataset(path: Path = DATASET) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def index_candidates(store: VectorStore, embedder: Embedder, dataset: dict[str, Any]) -> None:
    for cand in dataset["candidates"]:
        bullets = [ResumeBullet(bullet_id=b["bullet_id"], text=b["text"], company=cand["company"],
                                title=cand["title"]) for b in cand["bullets"]]
        index_resume(store, embedder, cand["resume_version_id"], bullets, candidate_id=cand["candidate_id"])


@dataclass
class QueryResult:
    jd_id: str
    clause: str
    type: str
    relevant: list[str]
    ranked: dict[str, list[str]] = field(default_factory=dict)  # pipeline -> bullet ids, best first
    rerank_scores: list[tuple[str, float]] = field(default_factory=list)  # every reranked candidate, best first


def _bullet_ids(items: Sequence[Any]) -> list[str]:
    out: list[str] = []
    for m in items:
        bid = m.metadata.get("bullet_id", m.id)
        if bid not in out:
            out.append(bid)
    return out


def precision_at(ranked: Sequence[str], relevant: Sequence[str], k: int) -> float:
    rel = set(relevant)
    return len(set(ranked[:k]) & rel) / min(k, len(rel)) if rel else 0.0


def recall_at(ranked: Sequence[str], relevant: Sequence[str], k: int) -> float:
    rel = set(relevant)
    return len(set(ranked[:k]) & rel) / len(rel) if rel else 0.0


def reciprocal_rank(ranked: Sequence[str], relevant: Sequence[str], k: int = 10) -> float:
    for i, bid in enumerate(ranked[:k], 1):
        if bid in relevant:
            return 1.0 / i
    return 0.0


def run_benchmark(store: VectorStore, embedder: Embedder, reranker: Reranker | None = None, *,
                  dataset: dict[str, Any] | None = None, config: HybridConfig | None = None,
                  index: bool = True) -> list[QueryResult]:
    dataset = dataset or load_dataset()
    if index:
        index_candidates(store, embedder, dataset)
    config = config or HybridConfig()
    searcher = HybridSearcher(store, embedder, reranker=reranker, config=config)
    # Score the whole rerank pool once (no threshold), then apply thresholds here,
    # so one run can also sweep them (`threshold_sweep`).
    scorer = HybridSearcher(store, embedder, reranker=reranker, config=replace(config, threshold=-math.inf))
    results = []
    for jd in dataset["jds"]:
        for req in jd["requirements"]:
            trace = searcher.run(req["clause"], ChunkKind.RESUME_BULLET, top_k=10, rerank=False)
            qr = QueryResult(jd["jd_id"], req["clause"], req["type"], req["relevant"])
            qr.ranked["bm25"] = _bullet_ids(trace.bm25)
            qr.ranked["dense"] = _bullet_ids(trace.dense)
            qr.ranked["hybrid"] = _bullet_ids(trace.fused)
            if reranker is not None:
                pool = scorer.search(req["clause"], ChunkKind.RESUME_BULLET, top_k=config.rerank_top_n)
                seen: set[str] = set()
                for h in pool:
                    bid = h.metadata.get("bullet_id", h.id)
                    if bid not in seen:
                        seen.add(bid)
                        qr.rerank_scores.append((bid, h.score))
                qr.ranked["hybrid+rerank"] = rerank_at(qr, config.threshold)
            results.append(qr)
    return results


def rerank_at(r: QueryResult, threshold: float | None, top_k: int = 10) -> list[str]:
    return [b for b, sc in r.rerank_scores if threshold is None or sc >= threshold][:top_k]


def threshold_sweep(results: Sequence[QueryResult], thresholds: Sequence[float]) -> dict[float, dict[str, float]]:
    """hybrid+rerank metrics if the cut-off were each of `thresholds`."""
    out = {}
    for t in thresholds:
        ranked = [(rerank_at(r, t), r.relevant) for r in results]
        out[t] = {
            "precision@3": statistics.fmean(precision_at(k, rel, 3) for k, rel in ranked),
            "precision": statistics.fmean(len(set(k) & set(rel)) / len(k) if k else 0.0 for k, rel in ranked),
            "recall@5": statistics.fmean(recall_at(k, rel, 5) for k, rel in ranked),
            "empty": sum(not k for k, _ in ranked),
        }
    return out


def rerank_score_stats(results: Sequence[QueryResult]) -> dict[str, dict[str, float]]:
    """Distribution of reranker scores for relevant vs other candidates in the pool."""
    groups: dict[str, list[float]] = {"relevant": [], "other": []}
    for r in results:
        for bid, sc in r.rerank_scores:
            groups["relevant" if bid in r.relevant else "other"].append(sc)
    out = {}
    for name, xs in groups.items():
        if not xs:
            continue
        xs = sorted(xs)
        q = lambda p: xs[min(len(xs) - 1, int(p * len(xs)))]  # noqa: E731
        out[name] = {"n": len(xs), "p10": q(0.10), "median": q(0.50), "p90": q(0.90), "max": xs[-1]}
    return out


def summarize(results: Sequence[QueryResult], *, by_type: bool = False) -> dict[str, dict[str, float]]:
    """Mean metrics per pipeline (and per clause type when `by_type`)."""
    groups: dict[str, list[QueryResult]] = {"all": list(results)}
    if by_type:
        for r in results:
            groups.setdefault(r.type, []).append(r)
    out: dict[str, dict[str, float]] = {}
    for gname, rs in groups.items():
        for p in PIPELINES:
            if not all(p in r.ranked for r in rs):
                continue
            key = p if gname == "all" else f"{p} [{gname}]"
            row = {
                "queries": len(rs),
                "precision@3": statistics.fmean(precision_at(r.ranked[p], r.relevant, 3) for r in rs),
                "mrr": statistics.fmean(reciprocal_rank(r.ranked[p], r.relevant) for r in rs),
                "recall@5": statistics.fmean(recall_at(r.ranked[p], r.relevant, 5) for r in rs),
            }
            if p == "hybrid+rerank":
                row["precision"] = statistics.fmean(
                    len(set(r.ranked[p]) & set(r.relevant)) / len(r.ranked[p]) if r.ranked[p] else 0.0 for r in rs)
                row["empty"] = sum(not r.ranked[p] for r in rs)
            out[key] = row
    return out


def per_jd(results: Sequence[QueryResult], pipeline: str) -> dict[str, float]:
    """Mean precision@3 of one pipeline for each JD."""
    by: dict[str, list[float]] = {}
    for r in results:
        by.setdefault(r.jd_id, []).append(precision_at(r.ranked[pipeline], r.relevant, 3))
    return {jd: statistics.fmean(v) for jd, v in by.items()}


def offline_store(embedder: Embedder) -> InMemoryVectorStore:
    return InMemoryVectorStore(embedder.model, embedder.dimensions)
