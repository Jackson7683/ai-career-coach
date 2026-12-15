"""Hybrid retrieval (P1-6): BM25 + dense vectors, Reciprocal Rank Fusion, cross-encoder reranking.

Request-time search for the API's agents (the gap analyzer matches each JD
requirement against a candidate's resume bullets). `HybridSearcher` runs the
whole pipeline over the chunks that the ingestion side (`pipelines.vectors`,
run by `warehouse_sync`) indexed; `bm25`, `fusion` and `rerank` hold the parts.
"""

from api.retrieval.bm25 import BM25Index, SparseMatch, tokenize
from api.retrieval.fusion import RRF_K, reciprocal_rank_fusion
from api.retrieval.hybrid import HybridConfig, HybridHit, HybridSearcher, SearchTrace
from api.retrieval.rerank import (
    BLUEPRINT_THRESHOLD, BgeReranker, Reranker, RerankerError, TermOverlapReranker, download_bge, reranker_from_env,
    threshold_from_env,
)

__all__ = [
    "BLUEPRINT_THRESHOLD",
    "RRF_K",
    "BM25Index",
    "BgeReranker",
    "HybridConfig",
    "HybridHit",
    "HybridSearcher",
    "Reranker",
    "RerankerError",
    "SearchTrace",
    "SparseMatch",
    "TermOverlapReranker",
    "download_bge",
    "reciprocal_rank_fusion",
    "reranker_from_env",
    "threshold_from_env",
    "tokenize",
]
