"""Hybrid retrieval: BM25 + dense vectors, fused by RRF, then cross-encoder reranked.

    query ─┬─> BM25 top-N  (exact rare tokens)        ─┐
           └─> dense top-N (cosine, gemini-embedding-2) ┴─> RRF (k=60) ─> top-K
                                         optional: top 25 ─> reranker ─> drop < threshold (if set) ─> top-K

The reranker is off by default: on our benchmark bge-reranker-large did not
improve on RRF and its scores don't support a fixed cut-off (see `rerank`).

Both channels search the same chunks: the BM25 index is built from the vector
store's own records (`BM25Index.from_store`), so ids line up. The typical
call is a JD requirement clause as the query against `resume_bullets` filtered
to one candidate; the same searcher runs resume bullets against
`jd_requirements` for job recommendations.

JD text that reaches here has been through the P1-3 injection scrubber at
ingestion. The reranker is a classifier, not a generative model, so no prompt
framing applies at this step.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from api.retrieval.bm25 import BM25Index, SparseMatch
from api.retrieval.fusion import RRF_K, reciprocal_rank_fusion
from api.retrieval.rerank import Reranker
from pipelines.vectors.chunking import ChunkKind
from pipelines.vectors.embedding import Embedder
from pipelines.vectors.index import NAMESPACES
from pipelines.vectors.store import Match, Metadata, VectorStore


@dataclass(frozen=True)
class HybridConfig:
    candidates: int = 50          # top-N taken from each channel before fusion
    rerank_top_n: int = 25        # fused candidates the cross-encoder reads
    rrf_k: int = RRF_K
    threshold: float | None = None  # drop reranked candidates scoring below this; None keeps all


@dataclass(frozen=True)
class HybridHit:
    id: str
    text: str
    score: float                  # rerank score when reranked, else the RRF score
    rrf_score: float
    bm25_rank: int | None = None  # 1-based rank in each channel, None if the channel missed it
    dense_rank: int | None = None
    bm25_score: float | None = None
    dense_score: float | None = None  # cosine similarity
    rerank_score: float | None = None
    metadata: Metadata = field(default_factory=dict)


@dataclass(frozen=True)
class SearchTrace:
    """Every stage of one search, for debugging and the precision benchmark."""
    query: str
    bm25: list[SparseMatch]
    dense: list[Match]
    fused: list[HybridHit]        # RRF order, all candidates
    hits: list[HybridHit]         # final answer: reranked and thresholded, or fused top-K
    reranked: bool


class HybridSearcher:
    def __init__(self, store: VectorStore, embedder: Embedder, *, reranker: Reranker | None = None,
                 config: HybridConfig | None = None) -> None:
        if store.model != embedder.model or store.dimensions != embedder.dimensions:
            raise ValueError(f"Store is for {store.model}/{store.dimensions}, embedder is "
                             f"{embedder.model}/{embedder.dimensions}")
        self.store = store
        self.embedder = embedder
        self.reranker = reranker
        self.config = config or HybridConfig()
        self._bm25: dict[str, BM25Index] = {}

    def bm25(self, namespace: str) -> BM25Index:
        """The namespace's BM25 index, built from the store on first use."""
        if namespace not in self._bm25:
            self._bm25[namespace] = BM25Index.from_store(self.store, namespace)
        return self._bm25[namespace]

    def refresh(self, namespace: str | None = None) -> None:
        """Drop cached BM25 indexes (call after indexing new chunks)."""
        if namespace is None:
            self._bm25.clear()
        else:
            self._bm25.pop(namespace, None)

    def run(self, text: str, kind: ChunkKind | str, *, top_k: int = 10,
            filter: Mapping[str, Any] | None = None, rerank: bool = True) -> SearchTrace:
        namespace = NAMESPACES[ChunkKind(kind)]
        cfg = self.config
        sparse = self.bm25(namespace).query(text, cfg.candidates, filter)
        [vector] = self.embedder.embed([text], query=True)
        dense = self.store.query(vector, cfg.candidates, namespace, dict(filter) if filter else None)

        by_id_sparse = {m.id: m for m in sparse}
        by_id_dense = {m.id: m for m in dense}
        fused: list[HybridHit] = []
        for id_, rrf, ranks in reciprocal_rank_fusion(
                {"bm25": [m.id for m in sparse], "dense": [m.id for m in dense]}, k=cfg.rrf_k):
            s, d = by_id_sparse.get(id_), by_id_dense.get(id_)
            meta = (d or s).metadata
            fused.append(HybridHit(
                id=id_, text=meta.get("text", ""), score=rrf, rrf_score=rrf,
                bm25_rank=ranks.get("bm25"), dense_rank=ranks.get("dense"),
                bm25_score=s.score if s else None, dense_score=d.score if d else None, metadata=meta,
            ))

        if not (rerank and self.reranker is not None):
            return SearchTrace(text, sparse, dense, fused, fused[:top_k], reranked=False)

        pool = fused[:cfg.rerank_top_n]
        scores = self.reranker.score(text, [h.text for h in pool])
        kept = [HybridHit(**{**h.__dict__, "score": sc, "rerank_score": sc})
                for h, sc in zip(pool, scores, strict=True) if cfg.threshold is None or sc >= cfg.threshold]
        kept.sort(key=lambda h: (-h.score, -h.rrf_score, h.id))
        return SearchTrace(text, sparse, dense, fused, kept[:top_k], reranked=True)

    def search(self, text: str, kind: ChunkKind | str, *, top_k: int = 10,
               filter: Mapping[str, Any] | None = None, rerank: bool = True) -> list[HybridHit]:
        return self.run(text, kind, top_k=top_k, filter=filter, rerank=rerank).hits
