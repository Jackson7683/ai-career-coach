"""Chunk -> embed -> upsert, re-embedding only what changed.

For each document, `index_documents`:
1. lists the chunk ids the store already holds for it (`<doc_id>#` prefix) and
   deletes the ones no longer produced (edited or removed lines);
2. skips chunks whose stored `content_hash` matches, so re-running a load
   costs no embedding calls;
3. embeds the rest in batches and upserts them with their metadata.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass

from pipelines.lake import StagedPosting
from pipelines.vectors.chunking import (
    Chunk, ChunkKind, ResumeBullet, chunk_job_posting, chunk_resume_bullets,
)
from pipelines.vectors.embedding import Embedder
from pipelines.vectors.store import Match, VectorRecord, VectorStore

NAMESPACES = {
    ChunkKind.JD_REQUIREMENT: "jd_requirements",
    ChunkKind.RESUME_BULLET: "resume_bullets",
}


@dataclass(frozen=True)
class IndexStats:
    documents: int = 0
    chunks: int = 0
    embedded: int = 0
    unchanged: int = 0
    deleted: int = 0

    def __add__(self, other: IndexStats) -> IndexStats:
        return IndexStats(*(a + b for a, b in zip(self.__dict__.values(), other.__dict__.values(), strict=True)))


def chunk_metadata(chunk: Chunk) -> dict:
    meta = {k: v for k, v in chunk.metadata.items() if v is not None}
    meta.update({
        "kind": chunk.kind.value,
        "doc_id": chunk.doc_id,
        "ordinal": chunk.ordinal,
        "text": chunk.text,
        "content_hash": chunk.content_hash,
        "is_required": chunk.is_required,
    })
    if chunk.section is not None:
        meta["section"] = chunk.section.value
    return meta


def index_documents(store: VectorStore, embedder: Embedder, docs: dict[str, Sequence[Chunk]],
                    namespace: str, *, batch_size: int = 128) -> IndexStats:
    """Make the store hold exactly `docs[doc_id]` for every doc_id given."""
    if store.model != embedder.model or store.dimensions != embedder.dimensions:
        raise ValueError(f"Store is for {store.model}/{store.dimensions}, embedder is "
                         f"{embedder.model}/{embedder.dimensions}")
    pending: list[Chunk] = []
    unchanged = deleted = total = 0
    for doc_id, chunks in docs.items():
        current = {c.chunk_id: c for c in chunks}
        total += len(current)
        stale = [i for i in store.list(f"{doc_id}#", namespace) if i not in current]
        deleted += store.delete(stale, namespace)
        stored = store.fetch(list(current), namespace)
        for cid, chunk in current.items():
            rec = stored.get(cid)
            if rec is not None and rec.metadata == chunk_metadata(chunk):
                unchanged += 1
            elif rec is not None and rec.metadata.get("content_hash") == chunk.content_hash:
                # Same text, new metadata (e.g. ordinal moved): no need to re-embed.
                store.upsert([VectorRecord(cid, rec.values, chunk_metadata(chunk))], namespace)
                unchanged += 1
            else:
                pending.append(chunk)

    for i in range(0, len(pending), batch_size):
        batch = pending[i:i + batch_size]
        vectors = embedder.embed([c.text for c in batch])
        store.upsert([VectorRecord(c.chunk_id, v, chunk_metadata(c)) for c, v in zip(batch, vectors, strict=True)],
                     namespace)
    return IndexStats(documents=len(docs), chunks=total, embedded=len(pending), unchanged=unchanged,
                      deleted=deleted)


def index_postings(store: VectorStore, embedder: Embedder, staged: Iterable[StagedPosting]) -> IndexStats:
    """Index JD requirement chunks. The doc id is the posting's dedup fingerprint (`posting_key`)."""
    docs: dict[str, list[Chunk]] = {}
    for rec in staged:
        docs[rec.fingerprint] = chunk_job_posting(rec.posting, rec.fingerprint)
    return index_documents(store, embedder, docs, NAMESPACES[ChunkKind.JD_REQUIREMENT])


def index_resume(store: VectorStore, embedder: Embedder, resume_version_id: str,
                 bullets: Sequence[ResumeBullet], *, candidate_id: str | None = None) -> IndexStats:
    chunks = chunk_resume_bullets(resume_version_id, bullets, candidate_id=candidate_id)
    return index_documents(store, embedder, {resume_version_id: chunks}, NAMESPACES[ChunkKind.RESUME_BULLET])


def search(store: VectorStore, embedder: Embedder, text: str, kind: ChunkKind, *, top_k: int = 10,
           filter: dict | None = None) -> list[Match]:
    """Embed `text` and return the top-K chunks of `kind` by cosine similarity."""
    [vector] = embedder.embed([text], query=True)
    return store.query(vector, top_k, NAMESPACES[kind], filter)


def group_by_doc(matches: Iterable[Match]) -> dict[str, list[Match]]:
    out: dict[str, list[Match]] = defaultdict(list)
    for m in matches:
        out[m.metadata.get("doc_id", m.id.split("#", 1)[0])].append(m)
    return dict(out)
