"""Chunking and dense vector indexing (P1-5).

JD requirements and resume bullets are chunked (`chunking`), embedded
(`embedding`: OpenAI `text-embedding-3-large` at 1536 dims, or an offline
hashing embedder) and upserted into pgvector (`store`) behind a
Pinecone-shaped interface. `index` ties them together and skips unchanged text.
"""

from pipelines.vectors.chunking import (
    Chunk, ChunkKind, ResumeBullet, SectionKind, chunk_job_posting, chunk_resume_bullets, parse_resume_bullets,
)
from pipelines.vectors.embedding import (
    DEFAULT_DIMENSIONS, Embedder, EmbeddingError, HashingEmbedder, OpenAIEmbedder, embedder_from_env,
)
from pipelines.vectors.index import (
    NAMESPACES, IndexStats, group_by_doc, index_documents, index_postings, index_resume, search,
)
from pipelines.vectors.store import InMemoryVectorStore, Match, PgVectorStore, VectorRecord, VectorStore

__all__ = [
    "DEFAULT_DIMENSIONS",
    "NAMESPACES",
    "Chunk",
    "ChunkKind",
    "Embedder",
    "EmbeddingError",
    "HashingEmbedder",
    "InMemoryVectorStore",
    "IndexStats",
    "Match",
    "OpenAIEmbedder",
    "PgVectorStore",
    "ResumeBullet",
    "SectionKind",
    "VectorRecord",
    "VectorStore",
    "chunk_job_posting",
    "chunk_resume_bullets",
    "embedder_from_env",
    "group_by_doc",
    "index_documents",
    "index_postings",
    "index_resume",
    "parse_resume_bullets",
    "search",
]
