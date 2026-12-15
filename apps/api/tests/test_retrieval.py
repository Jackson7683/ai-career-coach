import http.server
import math
import threading

import pytest

from api.retrieval import (
    BgeReranker, BM25Index, HybridConfig, HybridSearcher, RerankerError, TermOverlapReranker,
    reciprocal_rank_fusion, reranker_from_env, threshold_from_env, tokenize,
)
from api.retrieval.rerank import BGE_FILES, BGE_REPO, download_bge
from pipelines.vectors import (
    ChunkKind, HashingEmbedder, InMemoryVectorStore, PgVectorStore, ResumeBullet, index_resume,
)

BULLETS_A = [
    ResumeBullet(bullet_id="a1", text="Migrated a Sybase ASE trade database to PostgreSQL with zero downtime"),
    ResumeBullet(bullet_id="a2", text="Built FIX protocol order-routing gateways in Java"),
    ResumeBullet(bullet_id="a3", text="Designed Kafka event streams replacing nightly batch jobs"),
    ResumeBullet(bullet_id="a4", text="Mentored junior engineers through code reviews"),
]
BULLETS_B = [
    ResumeBullet(bullet_id="b1", text="Managed ventilated patients in a medical ICU"),
    ResumeBullet(bullet_id="b2", text="Wrote eBPF programs to trace kernel network latency"),
    ResumeBullet(bullet_id="b3", text="Designed Kafka consumers for clickstream events"),
]


def _store():
    e = HashingEmbedder()
    store = InMemoryVectorStore(e.model, e.dimensions)
    index_resume(store, e, "ra", BULLETS_A, candidate_id="cand-a")
    index_resume(store, e, "rb", BULLETS_B, candidate_id="cand-b")
    return store, e


# --- tokenizer and BM25 -------------------------------------------------------------

def test_tokenizer_keeps_tech_tokens_and_stems():
    toks = tokenize("Managed C++, C#, .NET and Node.js services; managing CI/CD for the FIX protocol.")
    assert {"c++", "c#", ".net", "node.js", "ci/cd", "fix", "protocol"} <= set(toks)
    assert toks.count("manag") == 2 and "servic" in toks
    assert "the" not in toks and "and" not in toks
    assert tokenize("nurse nurses nursing") == ["nurs"] * 3
    assert tokenize("running") == ["run"] and tokenize("process processes") == ["process"] * 2


def test_bm25_ranks_rare_terms_and_filters():
    idx = BM25Index()
    idx.add("d1", "Python services on AWS", {"owner": "x"})
    idx.add("d2", "Python and Sybase migration", {"owner": "y"})
    idx.add("d3", "Python data pipelines", {"owner": "x"})
    hits = idx.query("sybase python", 10)
    assert hits[0].id == "d2" and len(hits) == 3
    assert idx.idf("sybas") > idx.idf("python") > 0
    assert {h.id for h in idx.query("sybase python", 10, {"owner": "x"})} == {"d1", "d3"}
    assert idx.query("kubernetes", 10) == [] and idx.query("the and", 10) == []


def test_bm25_score_matches_okapi_formula():
    idx = BM25Index(k1=1.2, b=0.75)
    idx.add("d1", "kafka kafka streams")
    idx.add("d2", "postgres tuning")
    [hit] = idx.query("kafka", 5)
    idf = math.log(1 + (2 - 1 + 0.5) / (1 + 0.5))
    avg = (3 + 2) / 2
    expected = idf * 2 * 2.2 / (2 + 1.2 * (1 - 0.75 + 0.75 * 3 / avg))
    assert hit.score == pytest.approx(expected)


def test_bm25_remove_and_replace_keep_stats_consistent():
    idx = BM25Index()
    idx.add("d1", "kafka streams")
    idx.add("d2", "kafka consumers")
    idx.remove("d1")
    idx.remove("missing")
    assert len(idx) == 1 and idx._df["kafka"] == 1 and idx._total_len == 2
    idx.add("d2", "postgres")
    assert idx.query("kafka", 5) == [] and idx.query("postgres", 5)[0].id == "d2"


def test_bm25_from_store_uses_chunk_text_and_metadata():
    store, _ = _store()
    idx = BM25Index.from_store(store, "resume_bullets")
    assert len(idx) == 7
    [top, *_] = idx.query("Sybase", 3)
    assert top.metadata["bullet_id"] == "a1" and top.id.startswith("ra#")
    assert len(BM25Index.from_store(store, "resume_bullets", {"candidate_id": "cand-b"})) == 3


# --- RRF --------------------------------------------------------------------------

def test_rrf_uses_k60_and_one_based_ranks():
    fused = reciprocal_rank_fusion({"bm25": ["a", "b", "c"], "dense": ["b", "d"]})
    scores = {i: s for i, s, _ in fused}
    assert scores["b"] == pytest.approx(1 / 62 + 1 / 61)
    assert scores["a"] == pytest.approx(1 / 61)
    assert scores["d"] == pytest.approx(1 / 62)
    assert [i for i, *_ in fused] == ["b", "a", "d", "c"]
    assert {i: r for i, _, r in fused}["b"] == {"bm25": 2, "dense": 1}


def test_rrf_ties_break_on_best_rank_then_id_and_ignores_repeats():
    fused = reciprocal_rank_fusion({"x": ["a", "a", "b"], "y": ["b", "a"]}, k=0)
    # a: 1/1 + 1/2, b: 1/2 + 1/1 -> tie, both have best rank 1 -> id order
    assert [i for i, *_ in fused] == ["a", "b"]
    assert reciprocal_rank_fusion({}) == []
    with pytest.raises(ValueError):
        reciprocal_rank_fusion({"x": ["a"]}, k=-1)


# --- hybrid searcher ----------------------------------------------------------------

def test_hybrid_search_fuses_both_channels():
    store, e = _store()
    searcher = HybridSearcher(store, e)
    trace = searcher.run("Experience with Kafka event streaming", ChunkKind.RESUME_BULLET, top_k=3)
    assert not trace.reranked
    top = trace.hits[0]
    assert top.metadata["bullet_id"] == "a3"
    assert top.bm25_rank == 1 and top.dense_rank is not None
    assert top.rrf_score == pytest.approx(1 / (60 + top.bm25_rank) + 1 / (60 + top.dense_rank))
    assert top.text.startswith("Designed Kafka event streams")
    assert {h.id for h in trace.fused} == {m.id for m in trace.bm25} | {m.id for m in trace.dense}


def test_hybrid_search_respects_candidate_filter_in_both_channels():
    store, e = _store()
    hits = HybridSearcher(store, e).search("Kafka", "resume_bullet", filter={"candidate_id": "cand-b"})
    assert hits and all(h.metadata["candidate_id"] == "cand-b" for h in hits)
    assert hits[0].metadata["bullet_id"] == "b3"


def test_rerank_drops_below_threshold_and_reorders():
    store, e = _store()

    class Fixed:
        name = "fixed"

        def score(self, query, texts):
            return [0.95 if "Kafka consumers" in t else 0.75 if "Kafka event" in t else 0.2 for t in texts]

    searcher = HybridSearcher(store, e, reranker=Fixed(), config=HybridConfig(threshold=0.70))
    trace = searcher.run("Kafka event streams", ChunkKind.RESUME_BULLET)
    assert trace.reranked
    assert [h.metadata["bullet_id"] for h in trace.hits] == ["b3", "a3"]
    assert trace.hits[0].score == trace.hits[0].rerank_score == 0.95
    assert len(trace.fused) > 2  # the rest were dropped by the 0.70 threshold
    no_rerank = searcher.search("Kafka event streams", ChunkKind.RESUME_BULLET, rerank=False)
    assert no_rerank[0].rerank_score is None
    # default: no cut-off, the reranker only reorders
    kept = HybridSearcher(store, e, reranker=Fixed()).run("Kafka event streams", ChunkKind.RESUME_BULLET)
    assert [h.metadata["bullet_id"] for h in kept.hits[:2]] == ["b3", "a3"]
    assert len(kept.hits) == min(10, len(kept.fused))


def test_rerank_reads_only_top_n_fused_candidates():
    store, e = _store()
    seen = []

    class Spy:
        name = "spy"

        def score(self, query, texts):
            seen.append(len(texts))
            return [1.0] * len(texts)

    HybridSearcher(store, e, reranker=Spy(), config=HybridConfig(rerank_top_n=2)).search(
        "Designed Kafka streams", ChunkKind.RESUME_BULLET)
    assert seen == [2]


def test_hybrid_refresh_picks_up_new_chunks_and_checks_model():
    store, e = _store()
    searcher = HybridSearcher(store, e)
    assert not searcher.bm25("resume_bullets").query("Terraform", 5)
    index_resume(store, e, "rc", [ResumeBullet(bullet_id="c1", text="Codified AWS infrastructure in Terraform")])
    assert not searcher.bm25("resume_bullets").query("Terraform", 5)  # cached
    searcher.refresh("resume_bullets")
    assert searcher.search("Terraform modules", ChunkKind.RESUME_BULLET)[0].metadata["bullet_id"] == "c1"
    with pytest.raises(ValueError):
        HybridSearcher(InMemoryVectorStore("other", e.dimensions), e)


def test_term_overlap_reranker():
    r = TermOverlapReranker()
    assert r.score("Kafka streams", ["Kafka event streams", "Kafka", "Postgres"]) == [1.0, 0.5, 0.0]
    assert r.score("the and", ["x"]) == [0.0]


# --- bge reranker -----------------------------------------------------------------

class _Enc:
    def __init__(self, n):
        self.ids = list(range(n))
        self.attention_mask = [1] * n
        self.type_ids = [0] * n


class _FakeTokenizer:
    def encode_batch(self, pairs):
        return [_Enc(4) for _ in pairs]


class _FakeSession:
    def __init__(self, logits):
        self.logits = list(logits)
        self.calls = []

    def get_inputs(self):
        class I:
            def __init__(self, name):
                self.name = name
        return [I("input_ids"), I("attention_mask")]

    def run(self, outputs, feeds):
        import numpy as np
        self.calls.append(sorted(feeds))
        n = feeds["input_ids"].shape[0]
        out, self.logits = self.logits[:n], self.logits[n:]
        return [np.array(out, dtype=np.float32).reshape(n, 1)]


def test_bge_reranker_feeds_model_inputs_and_applies_sigmoid():
    pytest.importorskip("numpy")
    session = _FakeSession([0.0, 2.0, -2.0])
    r = BgeReranker(session=session, tokenizer=_FakeTokenizer(), batch_size=2)
    scores = r.score("query", ["a", "b", "c"])
    assert scores == pytest.approx([0.5, 1 / (1 + math.exp(-2)), 1 / (1 + math.exp(2))])
    assert session.calls == [["attention_mask", "input_ids"]] * 2  # batched, no token_type_ids
    assert r.score("q", []) == []


def test_bge_reranker_query_template_and_output_shape_guard():
    pytest.importorskip("numpy")
    seen = []

    class Tok(_FakeTokenizer):
        def encode_batch(self, pairs):
            seen.extend(q for q, _ in pairs)
            return super().encode_batch(pairs)

    r = BgeReranker(session=_FakeSession([1.0]), tokenizer=Tok(), query_template="Does it show: {query}?")
    assert r.logits("CPA", ["x"]) == [1.0] and seen == ["Does it show: CPA?"]
    with pytest.raises(ValueError):
        BgeReranker(query_template="no placeholder")

    class Hidden(_FakeSession):
        def run(self, outputs, feeds):
            import numpy as np
            return [np.zeros((feeds["input_ids"].shape[0], 4, 8), dtype=np.float32)]

    with pytest.raises(RerankerError, match="one logit per pair"):
        BgeReranker(session=Hidden([]), tokenizer=_FakeTokenizer()).score("q", ["a"])


def test_bge_reranker_missing_files_and_env(tmp_path):
    with pytest.raises(RerankerError, match="download_reranker"):
        BgeReranker(tmp_path).score("q", ["t"])
    assert reranker_from_env({"RERANKER_MODEL_DIR": str(tmp_path)}) is None
    assert reranker_from_env({"RERANKER_PROVIDER": "none"}) is None
    assert threshold_from_env({}) is None and threshold_from_env({"RERANKER_THRESHOLD": "0.01"}) == 0.01
    for f in BGE_FILES:
        (tmp_path / f).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / f).write_bytes(b"x")
    assert reranker_from_env({"RERANKER_MODEL_DIR": str(tmp_path)}) is None  # opt-in even with the files present
    r = reranker_from_env({"RERANKER_PROVIDER": "bge", "RERANKER_MODEL_DIR": str(tmp_path),
                           "RERANKER_QUERY_TEMPLATE": "Q: {query}"})
    assert isinstance(r, BgeReranker) and r.model_dir == tmp_path and r.query_template == "Q: {query}"
    with pytest.raises(ValueError):
        reranker_from_env({"RERANKER_PROVIDER": "openai"})


def test_download_bge_fetches_pinned_files_once(tmp_path):
    root = tmp_path / "hf"
    for f in BGE_FILES:
        p = root / BGE_REPO / "resolve" / "rev1" / f
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(f"content of {f}")
    handler = lambda *a, **kw: http.server.SimpleHTTPRequestHandler(*a, directory=str(root), **kw)  # noqa: E731
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        logs: list[str] = []
        dest = tmp_path / "model"
        download_bge(dest, revision="rev1", base_url=f"http://127.0.0.1:{server.server_port}", progress=logs.append)
        assert (dest / "onnx" / "model.onnx").read_text() == "content of onnx/model.onnx"
        assert len(logs) == 3
        download_bge(dest, revision="rev1", base_url=f"http://127.0.0.1:{server.server_port}", progress=logs.append)
        assert len(logs) == 3  # nothing fetched again
    finally:
        server.shutdown()


def test_bge_reranker_runs_a_real_onnx_graph(tmp_path):
    """End to end through onnxruntime and tokenizers with a tiny stand-in graph.

    The graph mimics the cross-encoder's interface (int64 input_ids and
    attention_mask in, one logit per pair out): logit = sum(mask) - 6.
    Needs the `rerank` extra and the `onnx` package to build the graph.
    """
    onnx = pytest.importorskip("onnx")
    pytest.importorskip("onnxruntime")
    tokenizers = pytest.importorskip("tokenizers")
    from onnx import TensorProto, helper

    mask = helper.make_tensor_value_info("attention_mask", TensorProto.INT64, ["b", "s"])
    ids = helper.make_tensor_value_info("input_ids", TensorProto.INT64, ["b", "s"])
    out = helper.make_tensor_value_info("logits", TensorProto.FLOAT, ["b", 1])
    nodes = [
        helper.make_node("Cast", ["attention_mask"], ["mf"], to=TensorProto.FLOAT),
        helper.make_node("ReduceSum", ["mf", "axes"], ["s"], keepdims=1),
        helper.make_node("Sub", ["s", "six"], ["logits"]),
        helper.make_node("Shape", ["input_ids"], ["unused"]),
    ]
    inits = [helper.make_tensor("axes", TensorProto.INT64, [1], [1]),
             helper.make_tensor("six", TensorProto.FLOAT, [], [6.0])]
    graph = helper.make_graph(nodes, "tiny", [ids, mask], [out, helper.make_tensor_value_info(
        "unused", TensorProto.INT64, [2])], inits)
    model = helper.make_model(graph, opset_imports=[helper.make_opsetid("", 18)])
    model.ir_version = 9
    (tmp_path / "onnx").mkdir()
    onnx.save(model, tmp_path / "onnx" / "model.onnx")
    (tmp_path / "onnx" / "model.onnx_data").write_bytes(b"")

    from tokenizers import Tokenizer, models, pre_tokenizers, processors
    vocab = {"<pad>": 1, "<s>": 0, "</s>": 2, "<unk>": 3, "kafka": 4, "streams": 5, "postgres": 6}
    tok = Tokenizer(models.WordLevel(vocab, unk_token="<unk>"))
    tok.pre_tokenizer = pre_tokenizers.Whitespace()
    tok.post_processor = processors.TemplateProcessing(
        single="<s> $A </s>", pair="<s> $A </s> </s> $B </s>", special_tokens=[("<s>", 0), ("</s>", 2)])
    tok.save(str(tmp_path / "tokenizer.json"))
    assert isinstance(tokenizers.Tokenizer.from_file(str(tmp_path / "tokenizer.json")), Tokenizer)

    r = BgeReranker(tmp_path, batch_size=2)
    scores = r.score("kafka", ["kafka streams", "postgres", "kafka streams postgres"])
    # tokens per pair: <s> kafka </s> </s> doc... </s> -> 5 + len(doc); padding is masked out
    expected = [1 / (1 + math.exp(-(5 + n - 6))) for n in (2, 1, 3)]
    assert scores == pytest.approx(expected, rel=1e-5)


# --- pgvector scan ------------------------------------------------------------------

def test_pgvector_scan_feeds_hybrid_search(pg_conn):
    e = HashingEmbedder()
    store = PgVectorStore(pg_conn, e.model, e.dimensions)
    store.ensure_schema()
    index_resume(store, e, "ra", BULLETS_A, candidate_id="cand-a")
    index_resume(store, e, "rb", BULLETS_B, candidate_id="cand-b")
    pg_conn.commit()
    mem, _ = _store()
    assert store.scan("resume_bullets") == mem.scan("resume_bullets")
    assert [i for i, _ in store.scan("resume_bullets", {"candidate_id": "cand-b"})] == \
        [i for i, _ in mem.scan("resume_bullets", {"candidate_id": "cand-b"})]
    pg_hits = HybridSearcher(store, e).search("Kafka event streams", ChunkKind.RESUME_BULLET)
    mem_hits = HybridSearcher(mem, e).search("Kafka event streams", ChunkKind.RESUME_BULLET)
    assert [h.id for h in pg_hits] == [h.id for h in mem_hits]
