"""Hybrid retrieval (P1-6): BM25 + dense vectors, Reciprocal Rank Fusion, cross-encoder reranking.

`HybridSearcher` runs the whole pipeline over the chunks indexed by
`pipelines.vectors`; `bm25`, `fusion` and `rerank` hold the parts.
"""

from pipelines.search.bm25 import BM25Index, SparseMatch, tokenize
from pipelines.search.fusion import RRF_K, reciprocal_rank_fusion
from pipelines.search.hybrid import HybridConfig, HybridHit, HybridSearcher, SearchTrace
from pipelines.search.rerank import (
    RERANK_THRESHOLD, BgeReranker, Reranker, RerankerError, TermOverlapReranker, download_bge, reranker_from_env,
)

__all__ = [
    "RERANK_THRESHOLD",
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
    "tokenize",
]
