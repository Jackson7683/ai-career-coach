import json
import math
import random
import statistics
import time
from datetime import UTC, datetime
from pathlib import Path

import pytest

from pipelines.lake import StagedPosting
from pipelines.transform import JobPosting, JobSource, fingerprint_posting
from pipelines.vectors import (
    ChunkKind, GeminiEmbedder, HashingEmbedder, InMemoryVectorStore, PgVectorStore, ResumeBullet, SectionKind,
    VectorRecord, chunk_job_posting, chunk_resume_bullets, embedder_from_env, index_documents, index_postings,
    index_resume, parse_resume_bullets, search,
)
from pipelines.vectors.chunking import MAX_CHUNK_CHARS, chunk_id
from pipelines.vectors.embedding import EmbeddingError
from pipelines.vectors.store import filter_sql

SAMPLES = Path(__file__).resolve().parents[2] / "mcp_servers" / "job_fetcher" / "samples" / "normalized"

JD = """About Acme
Acme builds payment rails for small businesses. We are a fun team.

What you'll do
- Design and run Kafka streaming pipelines for payments data
- Own PostgreSQL schema changes and query tuning

Requirements
- 5+ years of Python
- Experience with distributed systems
- 5+ years of Python

Nice to have
- Rust
- Terraform on AWS

Benefits
- Unlimited PTO
- 401(k) matching

Acme is an equal opportunity employer."""

RESUME = """Jane Doe
Experience
Senior Engineer, Bank Co
- Built a low-latency FIX order router in Java Vert.x handling 40k msgs/s
- Migrated 200 Sybase stored procedures to PostgreSQL,
  cutting batch time by 60%
* Mentored 4 engineers

Education
B.S. Computer Science"""


def _posting(desc=JD, job_id="1", title="Senior Data Engineer", company="Acme") -> JobPosting:
    return JobPosting(source=JobSource.GREENHOUSE, source_job_id=job_id, board="acme", company=company,
                      title=title, description_text=desc)


def _staged(p: JobPosting) -> StagedPosting:
    return StagedPosting(fingerprint=fingerprint_posting(p), posting=p, first_seen_at=datetime(2026, 12, 13, tzinfo=UTC))


# --- chunking ----------------------------------------------------------------------

def test_jd_chunks_keep_requirements_and_skip_boilerplate():
    chunks = chunk_job_posting(_posting(), "pk1")
    texts = [c.text for c in chunks]
    assert texts == [
        "Design and run Kafka streaming pipelines for payments data",
        "Own PostgreSQL schema changes and query tuning",
        "5+ years of Python",  # the repeated line is kept once
        "Experience with distributed systems",
        "Terraform on AWS",  # "Rust" is below MIN_CHUNK_CHARS
    ]
    by_text = {c.text: c for c in chunks}
    assert by_text["Own PostgreSQL schema changes and query tuning"].section is SectionKind.RESPONSIBILITY
    assert by_text["5+ years of Python"].section is SectionKind.REQUIRED
    assert by_text["Terraform on AWS"].is_required is False
    assert by_text["5+ years of Python"].is_required is True
    assert [c.ordinal for c in chunks] == list(range(len(chunks)))
    assert all(c.kind is ChunkKind.JD_REQUIREMENT and c.doc_id == "pk1" for c in chunks)
    assert chunks[0].metadata == {"source": "greenhouse", "company": "Acme", "title": "Senior Data Engineer"}


def test_jd_chunk_ids_are_stable_and_prefixed():
    a = chunk_job_posting(_posting(), "pk1")
    b = chunk_job_posting(_posting(), "pk1")
    assert [c.chunk_id for c in a] == [c.chunk_id for c in b]
    assert all(c.chunk_id.startswith("pk1#") for c in a)
    assert len({c.chunk_id for c in a}) == len(a)
    assert chunk_job_posting(_posting(), "pk2")[0].chunk_id != a[0].chunk_id


def test_chunk_id_rejects_bad_doc_ids():
    for bad in ("", "a#b", "x" * 129):
        with pytest.raises(ValueError):
            chunk_id(ChunkKind.RESUME_BULLET, bad, "k")


def test_jd_without_sections_falls_back_to_bullets_then_sentences():
    bullets = chunk_job_posting(_posting("We need help.\n- Operate forklifts safely\n- Keep the warehouse clean"), "p")
    assert [c.text for c in bullets] == ["Operate forklifts safely", "Keep the warehouse clean"]
    prose = chunk_job_posting(_posting("Join our clinic as a registered nurse caring for patients."), "p")
    assert [c.text for c in prose] == ["Join our clinic as a registered nurse caring for patients."]


def test_unplaced_header_keeps_bullets_not_prose():
    desc = ("A World-Changing Company\nWe build software for everyone and we love it a lot.\n\n"
            "Administrative Business Partner (Foundry)\n- Handle complex calendars\n- Book travel arrangements")
    assert [c.text for c in chunk_job_posting(_posting(desc), "p")] == [
        "Handle complex calendars", "Book travel arrangements"]


def test_long_lines_split_under_limit():
    long = " ".join(f"Sentence {i} talks about building pipelines with tool{i}." for i in range(40))
    chunks = chunk_job_posting(_posting("Requirements\n- " + long), "p")
    assert len(chunks) > 1
    assert all(len(c.text) <= MAX_CHUNK_CHARS for c in chunks)
    assert " ".join(c.text for c in chunks) == long


def test_header_like_sentences_are_not_headers():
    desc = "Requirements\n5+ years of experience\nYou will love it here.\n- SQL"
    texts = [c.text for c in chunk_job_posting(_posting(desc), "p")]
    assert texts == ["5+ years of experience", "You will love it here."]  # "SQL" is under MIN_CHUNK_CHARS


@pytest.mark.parametrize("path", sorted(SAMPLES.glob("*.json")), ids=lambda p: p.stem)
def test_sample_postings_chunk(path):
    posting = JobPosting.model_validate(json.loads(path.read_text()))
    chunks = chunk_job_posting(posting, "sample")
    assert len(chunks) >= 2
    joined = " ".join(c.text for c in chunks).lower()
    assert "equal opportunity" not in joined
    assert all(len(c.text) <= MAX_CHUNK_CHARS for c in chunks)


def test_parse_and_chunk_resume_bullets():
    bullets = parse_resume_bullets(RESUME)
    assert [b.text for b in bullets] == [
        "Built a low-latency FIX order router in Java Vert.x handling 40k msgs/s",
        "Migrated 200 Sybase stored procedures to PostgreSQL, cutting batch time by 60%",
        "Mentored 4 engineers",
    ]
    assert [b.bullet_id for b in bullets] == ["b_0", "b_1", "b_2"]
    chunks = chunk_resume_bullets("rv1", bullets, candidate_id="jie")
    assert [c.metadata["bullet_id"] for c in chunks] == ["b_0", "b_1", "b_2"]
    assert chunks[0].metadata["candidate_id"] == "jie"
    assert all(c.kind is ChunkKind.RESUME_BULLET and c.chunk_id.startswith("rv1#") for c in chunks)


# --- embedders ---------------------------------------------------------------------

def test_hashing_embedder_is_deterministic_and_normalized():
    e = HashingEmbedder()
    a, b, c = e.embed(["Kafka streaming pipelines", "Kafka streaming pipelines", "Registered nurse, ICU"])
    assert len(a) == 1536 and a == b
    assert math.isclose(sum(x * x for x in a), 1.0, rel_tol=1e-9)
    dot = lambda u, v: sum(x * y for x, y in zip(u, v))  # noqa: E731
    [d] = e.embed(["Built Kafka streaming pipelines for payments"])
    assert dot(a, d) > dot(c, d)
    assert e.embed([""])[0] == [0.0] * 1536


def test_embedder_from_env():
    assert isinstance(embedder_from_env({}), HashingEmbedder)
    assert isinstance(embedder_from_env({"GEMINI_API_KEY": "g-test"}), GeminiEmbedder)
    assert isinstance(embedder_from_env({"GOOGLE_API_KEY": "g-test"}), GeminiEmbedder)
    assert isinstance(embedder_from_env({"GEMINI_API_KEY": "g-test", "EMBEDDING_PROVIDER": "hashing"}),
                      HashingEmbedder)
    ge = embedder_from_env({"GEMINI_API_KEY": "g-test"})
    assert (ge.model, ge.dimensions) == ("gemini-embedding-2", 1536)
    with pytest.raises(EmbeddingError):
        embedder_from_env({"EMBEDDING_PROVIDER": "gemini"})
    with pytest.raises(ValueError):
        embedder_from_env({"EMBEDDING_PROVIDER": "nope"})


def test_gemini_embedder_request_shape(monkeypatch):
    sent = []

    class Resp:
        def __init__(self, body):
            self.body = body

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def read(self, *a):
            return self.body

    def fake_urlopen(req, timeout):
        payload = json.loads(req.data)
        sent.append((req.full_url, req.headers, payload))
        embeddings = [{"values": [float(i + 1)] + [0.0] * 3} for i in range(len(payload["requests"]))]
        return Resp(json.dumps({"embeddings": embeddings}).encode())

    monkeypatch.setattr("urllib.request.urlopen", fake_urlopen)
    e = GeminiEmbedder("g-test", dimensions=4, batch_size=2)
    out = e.embed(["Kafka pipelines", "b", ""])
    assert out == [[1.0, 0.0, 0.0, 0.0]] * 3  # normalized
    assert len(sent) == 2
    url, headers, payload = sent[0]
    assert url == "https://generativelanguage.googleapis.com/v1beta/models/gemini-embedding-2:batchEmbedContents"
    assert headers["X-goog-api-key"] == "g-test"
    assert payload["requests"][0] == {
        "model": "models/gemini-embedding-2",
        "content": {"parts": [{"text": "title: none | text: Kafka pipelines"}]},
        "output_dimensionality": 4,
    }
    assert sent[1][2]["requests"][0]["content"]["parts"][0]["text"] == "title: none | text:  "

    e.embed(["streaming"], query=True)
    assert sent[2][2]["requests"][0]["content"]["parts"][0]["text"] == "task: search result | query: streaming"


def test_gemini_embedder_raises_on_bad_response(monkeypatch):
    class Resp:
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def read(self, *a):
            return b'{"embeddings": [{"values": [1.0, 0.0]}]}'

    monkeypatch.setattr("urllib.request.urlopen", lambda req, timeout: Resp())
    with pytest.raises(EmbeddingError):
        GeminiEmbedder("g-test", dimensions=4).embed(["a"])


# --- filters & in-memory store -----------------------------------------------------

def test_filter_sql_translation():
    assert filter_sql(None) == ("TRUE", [])
    sql, params = filter_sql({"doc_id": "x", "section": {"$in": ["required", "preferred"]},
                              "is_required": {"$ne": False}})
    assert sql == ("(metadata @> %s::jsonb) AND (metadata @> %s::jsonb OR metadata @> %s::jsonb) "
                   "AND NOT (metadata @> %s::jsonb)")
    assert params == ['{"doc_id": "x"}', '{"section": "required"}', '{"section": "preferred"}',
                      '{"is_required": false}']
    with pytest.raises(ValueError):
        filter_sql({"bad field": 1})
    with pytest.raises(ValueError):
        filter_sql({"x": {"$gt": 1}})


def test_index_and_search_in_memory():
    e = HashingEmbedder()
    store = InMemoryVectorStore(e.model, e.dimensions)
    p1 = _posting()
    p2 = _posting("Requirements\n- Registered nurse license\n- ICU patient care experience",
                  job_id="2", title="ICU Nurse", company="Clinic")
    stats = index_postings(store, e, [_staged(p1), _staged(p2)])
    assert stats.documents == 2 and stats.embedded == stats.chunks == 7 and stats.unchanged == 0

    hits = search(store, e, "streaming pipelines with Kafka", ChunkKind.JD_REQUIREMENT, top_k=3)
    assert hits[0].metadata["text"] == "Design and run Kafka streaming pipelines for payments data"
    assert hits[0].metadata["doc_id"] == fingerprint_posting(p1)
    assert hits[0].score > hits[1].score

    nurse = search(store, e, "nurse", ChunkKind.JD_REQUIREMENT, top_k=5,
                   filter={"company": "Clinic", "is_required": True})
    assert {m.metadata["company"] for m in nurse} == {"Clinic"}

    # Re-indexing the same postings embeds nothing.
    again = index_postings(store, e, [_staged(p1), _staged(p2)])
    assert again.embedded == 0 and again.unchanged == 7 and again.deleted == 0


def test_reindex_replaces_changed_and_removed_chunks():
    e = HashingEmbedder()
    store = InMemoryVectorStore(e.model, e.dimensions)
    bullets = parse_resume_bullets(RESUME)
    index_resume(store, e, "rv1", bullets, candidate_id="jie")
    edited = [bullets[0], ResumeBullet(bullet_id="b_1", text="Migrated Sybase to PostgreSQL 16")]
    stats = index_resume(store, e, "rv1", edited, candidate_id="jie")
    assert (stats.embedded, stats.unchanged, stats.deleted) == (1, 1, 1)
    assert len(store.list("rv1#", "resume_bullets")) == 2
    texts = {r.metadata["text"] for r in store.fetch(store.list("rv1#", "resume_bullets"), "resume_bullets").values()}
    assert "Migrated Sybase to PostgreSQL 16" in texts


def test_store_rejects_wrong_model_or_dimensions():
    store = InMemoryVectorStore("other-model", 1536)
    with pytest.raises(ValueError):
        index_documents(store, HashingEmbedder(), {}, "ns")
    with pytest.raises(ValueError):
        InMemoryVectorStore("m", 3).upsert([VectorRecord("a", [1.0, 0.0])], "ns")


# --- pgvector ----------------------------------------------------------------------

@pytest.fixture
def pg_store(pg_conn):
    e = HashingEmbedder()
    store = PgVectorStore(pg_conn, e.model, e.dimensions)
    store.ensure_schema()
    pg_conn.commit()
    return store


def test_pgvector_schema_is_idempotent_and_checks_dimensions(pg_conn, pg_store):
    pg_store.ensure_schema()
    pg_conn.commit()
    with pytest.raises(ValueError):
        PgVectorStore(pg_conn, "m", 768).ensure_schema()
    pg_conn.rollback()
    with pytest.raises(ValueError):
        PgVectorStore(pg_conn, "m", 3072)


def test_pgvector_matches_in_memory_results(pg_conn, pg_store):
    e = HashingEmbedder()
    mem = InMemoryVectorStore(e.model, e.dimensions)
    staged = [_staged(_posting()),
              _staged(_posting("Requirements\n- Registered nurse license\n- ICU patient care experience",
                               job_id="2", title="ICU Nurse", company="Clinic"))]
    pg_stats = index_postings(pg_store, e, staged)
    index_postings(mem, e, staged)
    pg_conn.commit()
    assert pg_stats.embedded == 7 and pg_store.count("jd_requirements") == 7

    for query, flt in [("Kafka pipelines", None), ("nurse ICU", {"company": "Clinic"}),
                       ("Python", {"section": {"$in": ["required", "preferred"]}})]:
        got = search(pg_store, e, query, ChunkKind.JD_REQUIREMENT, top_k=4, filter=flt)
        want = search(mem, e, query, ChunkKind.JD_REQUIREMENT, top_k=4, filter=flt)
        assert len(got) == len(want)
        assert all(math.isclose(a.score, b.score, abs_tol=1e-5) for a, b in zip(got, want))
        # Ids agree except among near-tied scores (pgvector stores float32).
        assert [m.id for m in got if m.score > 0.05] == [m.id for m in want if m.score > 0.05]
        assert got[0].metadata == want[0].metadata

    again = index_postings(pg_store, e, staged)
    assert again.embedded == 0 and again.unchanged == 7


def test_pgvector_namespaces_and_models_are_isolated(pg_conn, pg_store):
    e = HashingEmbedder()
    index_resume(pg_store, e, "rv1", parse_resume_bullets(RESUME))
    other = PgVectorStore(pg_conn, "gemini-embedding-2", 1536)
    other.upsert([VectorRecord("rv1#x", e.embed(["FIX router"])[0], {"doc_id": "rv1"})], "resume_bullets")
    pg_conn.commit()
    assert pg_store.count("resume_bullets") == 3 and other.count("resume_bullets") == 1
    assert pg_store.query(e.embed(["FIX"])[0], 5, "jd_requirements") == []
    assert len(pg_store.list("rv1#", "resume_bullets")) == 3
    assert pg_store.list("rv1_", "resume_bullets") == []  # LIKE wildcards are escaped
    assert pg_store.delete(pg_store.list("rv1#", "resume_bullets"), "resume_bullets") == 3
    assert other.count() == 1


def test_pgvector_top_k_latency_under_50ms(pg_conn, pg_store):
    """P1-5 AC: top-K cosine query < 50 ms locally (HNSW, 1536 dims)."""
    rng = random.Random(7)
    n, dims = 3000, pg_store.dimensions

    def unit():
        v = [rng.gauss(0, 1) for _ in range(dims)]
        s = math.sqrt(sum(x * x for x in v))
        return [x / s for x in v]

    records = [VectorRecord(f"doc{i // 10}#{i:06d}", unit(), {"doc_id": f"doc{i // 10}", "bucket": i % 4})
               for i in range(n)]
    for i in range(0, n, 500):
        pg_store.upsert(records[i:i + 500], "bench")
    pg_conn.commit()
    with pg_conn.cursor() as cur:
        cur.execute("ANALYZE vectors.chunk_embeddings")
    pg_conn.commit()

    queries = [unit() for _ in range(30)]
    pg_store.query(queries[0], 10, "bench")  # warm up
    timings = []
    for q in queries:
        t = time.perf_counter()
        hits = pg_store.query(q, 10, "bench")
        timings.append((time.perf_counter() - t) * 1000)
        assert len(hits) == 10
    filtered = pg_store.query(queries[0], 10, "bench", filter={"bucket": 2})
    assert len(filtered) == 10 and all(m.metadata["bucket"] == 2 for m in filtered)
    p95 = statistics.quantiles(timings, n=20)[-1]
    assert p95 < 50, f"p95 {p95:.1f} ms"
