"""Cross-encoder rerankers.

A cross-encoder reads the query and one candidate together and outputs a
relevance score, which is slower than comparing embeddings but much sharper.
It runs on the top 25 fused candidates only (blueprint section 5).

Measured on the 10-JD benchmark (2026-12-15, Jie's Mac): bge-reranker-large is
set up correctly (BAAI's model-card example scores -5.6 / +5.8) but suits
requirement-vs-bullet pairs poorly. Right bullets scored 0.005-0.92 (median
0.13), wrong ones almost all < 0.001, so no fixed cut-off works, and the
blueprint's 0.70 dropped 33 of 40 clauses. Reordering alone did not beat hybrid
(precision@3 0.938 vs 0.950) and cost ~3 s per query on CPU. So reranking is
opt-in (`RERANKER_PROVIDER=bge`) and has no cut-off unless one is configured
(`RERANKER_THRESHOLD`, or `HybridConfig.threshold`).

- `BgeReranker`: `BAAI/bge-reranker-large` (XLM-RoBERTa, 560M params) through
  ONNX Runtime, using the ONNX export in BAAI's own model repo. The model
  outputs one logit per pair; the score is its sigmoid, in [0, 1], which is the
  scale a threshold applies to. Needs the `api[rerank]` extra
  (onnxruntime, tokenizers, numpy) and the model files (~2.3 GB), fetched once
  with `uv run python scripts/download_reranker.py` into
  `~/.cache/ai-career-coach/models/bge-reranker-large` (override with
  `RERANKER_MODEL_DIR`). PyTorch is not used: it has no Intel-Mac wheels for
  Python 3.13, while onnxruntime 1.23 does.
- `TermOverlapReranker`: deterministic offline stand-in for tests and CI. It
  scores the share of query terms that the candidate covers (BM25 tokens, IDF
  weighted when an index is given). Not a model, and its scores are not
  calibrated like bge's.

`reranker_from_env()` picks one from `RERANKER_PROVIDER` (`bge` | `none`,
default none) and `RERANKER_QUERY_TEMPLATE`; `threshold_from_env()` reads
`RERANKER_THRESHOLD` (unset: no cut-off).
"""

from __future__ import annotations

import math
import os
import shutil
import urllib.request
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any, Protocol, runtime_checkable

from api.retrieval.bm25 import BM25Index, tokenize

BLUEPRINT_THRESHOLD = 0.70  # blueprint section 5; too strict for bge-reranker-large on our data (see above)
BGE_REPO = "BAAI/bge-reranker-large"
# Pinned commit of the Hugging Face repo, so a re-download gets the same weights.
BGE_REVISION = "55611d7bca2a7133960a6d3b71e083071bbfc312"
BGE_FILES = ("onnx/model.onnx", "onnx/model.onnx_data", "tokenizer.json")
HF_BASE_URL = "https://huggingface.co"


@runtime_checkable
class Reranker(Protocol):
    name: str

    def score(self, query: str, texts: Sequence[str]) -> list[float]:
        """Relevance of each text to the query, in [0, 1], same order as `texts`."""
        ...


class RerankerError(RuntimeError):
    pass


def default_model_dir(env: dict[str, str] | None = None) -> Path:
    env = os.environ if env is None else env
    if env.get("RERANKER_MODEL_DIR"):
        return Path(env["RERANKER_MODEL_DIR"]).expanduser()
    return Path("~/.cache/ai-career-coach/models/bge-reranker-large").expanduser()


def bge_model_present(model_dir: Path) -> bool:
    return all((model_dir / f).is_file() for f in BGE_FILES)


def download_bge(model_dir: Path | None = None, *, revision: str = BGE_REVISION,
                 base_url: str = HF_BASE_URL, progress: Callable[[str], None] = print) -> Path:
    """Fetch the ONNX weights and tokenizer from the Hugging Face repo. Skips files already there."""
    model_dir = model_dir or default_model_dir()
    for name in BGE_FILES:
        dest = model_dir / name
        if dest.is_file():
            continue
        dest.parent.mkdir(parents=True, exist_ok=True)
        url = f"{base_url.rstrip('/')}/{BGE_REPO}/resolve/{revision}/{name}"
        progress(f"downloading {url}")
        tmp = dest.with_suffix(dest.suffix + ".part")
        with urllib.request.urlopen(url, timeout=60) as resp, open(tmp, "wb") as out:
            shutil.copyfileobj(resp, out, length=1 << 20)
        tmp.rename(dest)
    return model_dir


def _sigmoid(x: float) -> float:
    return 1.0 / (1.0 + math.exp(-x)) if x >= 0 else math.exp(x) / (1.0 + math.exp(x))


class BgeReranker:
    """`bge-reranker-large` cross-encoder on ONNX Runtime (CPU)."""

    name = "bge-reranker-large"

    def __init__(self, model_dir: Path | str | None = None, *, max_length: int = 512, batch_size: int = 16,
                 threads: int | None = None, query_template: str = "{query}", session: Any = None,
                 tokenizer: Any = None) -> None:
        if "{query}" not in query_template:
            raise ValueError("query_template must contain {query}")
        self.model_dir = Path(model_dir).expanduser() if model_dir else default_model_dir()
        # bge rerankers were trained on question -> passage pairs; a template such as
        # "Does this resume bullet show: {query}?" can phrase a JD requirement that way.
        self.query_template = query_template
        self.max_length = max_length
        self.batch_size = batch_size
        self.threads = threads
        self._session = session      # injectable for tests
        self._tokenizer = tokenizer

    def _load(self) -> None:
        if self._session is not None and self._tokenizer is not None:
            return
        if not bge_model_present(self.model_dir):
            raise RerankerError(f"bge-reranker-large files missing in {self.model_dir}; run "
                                "`uv run python scripts/download_reranker.py`")
        try:
            import onnxruntime as ort
            from tokenizers import Tokenizer
        except ImportError as exc:  # pragma: no cover - depends on the install
            raise RerankerError("Install the rerank extra: uv sync --all-packages --all-extras") from exc
        tok = Tokenizer.from_file(str(self.model_dir / "tokenizer.json"))
        tok.enable_truncation(self.max_length)  # pairs: the longer side is cut first
        tok.enable_padding(pad_id=tok.token_to_id("<pad>") or 1, pad_token="<pad>")
        opts = ort.SessionOptions()
        if self.threads:
            opts.intra_op_num_threads = self.threads
        self._session = ort.InferenceSession(str(self.model_dir / "onnx" / "model.onnx"), opts,
                                             providers=["CPUExecutionProvider"])
        self._tokenizer = tok

    def score(self, query: str, texts: Sequence[str]) -> list[float]:
        """Sigmoid of the model's logit, as FlagReranker's `normalize=True`."""
        return [_sigmoid(v) for v in self.logits(query, texts)]

    def logits(self, query: str, texts: Sequence[str]) -> list[float]:
        """Raw relevance logits (unbounded; higher is more relevant)."""
        if not texts:
            return []
        self._load()
        import numpy as np

        query = self.query_template.format(query=query)
        wanted = {i.name for i in self._session.get_inputs()}
        out: list[float] = []
        for start in range(0, len(texts), self.batch_size):
            batch = [(query, t) for t in texts[start:start + self.batch_size]]
            enc = self._tokenizer.encode_batch(batch)
            feeds = {
                "input_ids": np.array([e.ids for e in enc], dtype=np.int64),
                "attention_mask": np.array([e.attention_mask for e in enc], dtype=np.int64),
                "token_type_ids": np.array([e.type_ids for e in enc], dtype=np.int64),
            }
            (logits, *_) = self._session.run(None, {k: v for k, v in feeds.items() if k in wanted})
            logits = np.asarray(logits)
            if logits.size != len(batch):  # a sequence-classification head gives one logit per pair
                raise RerankerError(f"Expected one logit per pair, got output shape {logits.shape}; "
                                    "is onnx/model.onnx the sequence-classification export?")
            out += [float(v) for v in logits.reshape(-1)]
        return out


class TermOverlapReranker:
    """Offline stand-in: IDF-weighted share of query terms found in the candidate."""

    name = "term-overlap"

    def __init__(self, index: BM25Index | None = None) -> None:
        self.index = index

    def _weight(self, term: str) -> float:
        if self.index is None:
            return 1.0
        return self.index.idf(term) or 1.0

    def score(self, query: str, texts: Sequence[str]) -> list[float]:
        q = set(tokenize(query))
        total = sum(self._weight(t) for t in q)
        if not total:
            return [0.0] * len(texts)
        return [sum(self._weight(t) for t in q & set(tokenize(text))) / total for text in texts]


def reranker_from_env(env: dict[str, str] | None = None) -> Reranker | None:
    env = dict(os.environ) if env is None else env
    model_dir = default_model_dir(env)
    provider = (env.get("RERANKER_PROVIDER") or "none").lower()
    if provider == "bge":
        return BgeReranker(model_dir, query_template=env.get("RERANKER_QUERY_TEMPLATE") or "{query}")
    if provider == "none":
        return None
    raise ValueError(f"Unknown RERANKER_PROVIDER {provider!r} (use 'bge' or 'none')")


def threshold_from_env(env: dict[str, str] | None = None) -> float | None:
    """`RERANKER_THRESHOLD` as a float, or None (keep every reranked candidate)."""
    env = dict(os.environ) if env is None else env
    raw = (env.get("RERANKER_THRESHOLD") or "").strip()
    return float(raw) if raw else None
