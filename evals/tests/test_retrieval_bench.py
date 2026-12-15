"""P1-6 AC: precision benchmark on 10 sample JDs, run offline in CI.

Offline the dense channel is the lexical hashing embedder, so this gate mostly
guards BM25, fusion and the plumbing. The full gate with gemini-embedding-2 and
bge-reranker-large is `scripts/bench_hybrid_search.py` on a machine with the
key and the model.
"""

from evals.retrieval_bench import (
    load_dataset, offline_store, per_jd, precision_at, rerank_score_stats, run_benchmark, summarize,
    threshold_sweep,
)
from api.retrieval import TermOverlapReranker
from pipelines.vectors import HashingEmbedder


def test_dataset_has_10_jds_with_valid_labels():
    data = load_dataset()
    bullets = {b["bullet_id"] for c in data["candidates"] for b in c["bullets"]}
    assert len(data["jds"]) == 10 and len(bullets) == 60
    assert len({j["industry_sector"] for j in data["jds"]}) >= 4  # tech and non-tech
    for jd in data["jds"]:
        for req in jd["requirements"]:
            assert req["relevant"] and set(req["relevant"]) <= bullets
            assert req["type"] in ("lexical", "semantic", "mixed")


def test_precision_metric_caps_denominator():
    assert precision_at(["a", "x", "y"], ["a"], 3) == 1.0
    assert precision_at(["a", "x", "b"], ["a", "b"], 3) == 1.0
    assert precision_at(["x", "y", "z", "a"], ["a"], 3) == 0.0


def test_offline_hybrid_benchmark_passes_gate():
    e = HashingEmbedder()
    results = run_benchmark(offline_store(e), e)
    assert len(results) == 40
    s = summarize(results)
    assert s["hybrid"]["precision@3"] >= 0.80
    assert s["hybrid"]["recall@5"] >= 0.85
    assert s["bm25"]["precision@3"] >= 0.80
    assert min(per_jd(results, "hybrid").values()) >= 0.5
    assert "hybrid+rerank" not in s


def test_benchmark_rerank_pipeline_is_scored():
    e = HashingEmbedder()
    results = run_benchmark(offline_store(e), e, TermOverlapReranker())
    row = summarize(results)["hybrid+rerank"]
    assert {"precision@3", "precision", "empty"} <= set(row)
    assert all(len(r.rerank_scores) == len({b for b, _ in r.rerank_scores}) for r in results)
    sweep = threshold_sweep(results, (0.0, 0.7, 1.01))
    assert sweep[0.0]["empty"] == 0 and sweep[1.01]["empty"] == 40
    assert sweep[0.0]["precision@3"] == row["precision@3"]  # default: no cut-off
    stats = rerank_score_stats(results)
    assert stats["relevant"]["median"] > stats["other"]["median"]
