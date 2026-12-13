"""Text embedders.

- `GeminiEmbedder`: Google's `gemini-embedding-2` through the Gemini API,
  shortened to 1536 dimensions (`output_dimensionality`; the model is trained
  with Matryoshka learning and renormalizes truncated vectors). Uses the REST
  API through the standard library so the base `pipelines` install, and the
  stock Airflow image, need no extra package. Needs `GEMINI_API_KEY`.
- `HashingEmbedder`: deterministic, offline feature hashing of words and word
  pairs. It is a lexical stand-in for tests, CI and local runs without a key,
  not a semantic model. Its vectors live under their own model name, so they
  are never compared with Gemini vectors.

Retrieval is asymmetric: documents (JD requirements, resume bullets) and search
queries are embedded differently, so `embed(texts, query=True)` is for queries.
`gemini-embedding-2` takes no `task_type`; the task goes into the text as a
prefix (`title: none | text: ...` for documents, `task: search result | query:
...` for queries). Switching models means re-embedding everything, because
embedding spaces of different models are incompatible.

`embedder_from_env()` picks one from `EMBEDDING_PROVIDER` (`gemini` | `hashing`).
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
import time
import urllib.error
import urllib.request
from collections.abc import Sequence
from typing import Protocol, runtime_checkable

DEFAULT_DIMENSIONS = 1536
GEMINI_MODEL = "gemini-embedding-2"
GEMINI_BASE_URL = "https://generativelanguage.googleapis.com/v1beta"


@runtime_checkable
class Embedder(Protocol):
    model: str          # stored with every vector; queries only match vectors of the same model
    dimensions: int

    def embed(self, texts: Sequence[str], *, query: bool = False) -> list[list[float]]:
        """Embed documents, or search queries with `query=True`."""
        ...


def l2_normalize(vec: list[float]) -> list[float]:
    norm = math.sqrt(sum(v * v for v in vec))
    return [v / norm for v in vec] if norm else vec


_TOKEN_RE = re.compile(r"[a-z0-9][a-z0-9+#.]*[a-z0-9+#]|[a-z0-9]")


class HashingEmbedder:
    """Signed feature hashing of lower-cased words and adjacent word pairs, L2-normalized."""

    def __init__(self, dimensions: int = DEFAULT_DIMENSIONS) -> None:
        self.dimensions = dimensions
        self.model = f"hashing-v1-{dimensions}"

    def _vector(self, text: str) -> list[float]:
        vec = [0.0] * self.dimensions
        tokens = _TOKEN_RE.findall(text.lower())
        features = tokens + [f"{a} {b}" for a, b in zip(tokens, tokens[1:], strict=False)]
        for feat in features:
            h = hashlib.blake2b(feat.encode("utf-8"), digest_size=8).digest()
            idx = int.from_bytes(h[:4], "big") % self.dimensions
            vec[idx] += 1.0 if h[4] & 1 else -1.0
        return l2_normalize(vec)

    def embed(self, texts: Sequence[str], *, query: bool = False) -> list[list[float]]:
        return [self._vector(t) for t in texts]  # symmetric: queries and documents alike


class EmbeddingError(RuntimeError):
    pass


def gemini_api_key(env: dict[str, str] | None = None) -> str | None:
    env = os.environ if env is None else env
    return env.get("GEMINI_API_KEY") or env.get("GOOGLE_API_KEY")


class GeminiEmbedder:
    """Gemini API `batchEmbedContents`, batched, with retry on 429 and 5xx."""

    def __init__(self, api_key: str | None = None, *, model: str = GEMINI_MODEL,
                 dimensions: int = DEFAULT_DIMENSIONS, base_url: str | None = None,
                 batch_size: int = 100, max_retries: int = 5, timeout: float = 60.0) -> None:
        self.api_key = api_key or gemini_api_key()
        if not self.api_key:
            raise EmbeddingError("GEMINI_API_KEY is not set (put it in .env.local)")
        self.model = model
        self.dimensions = dimensions
        self.base_url = (base_url or os.environ.get("GEMINI_BASE_URL") or GEMINI_BASE_URL).rstrip("/")
        self.batch_size = batch_size  # the API takes at most 100 requests per batch call
        self.max_retries = max_retries
        self.timeout = timeout

    @staticmethod
    def format_text(text: str, *, query: bool) -> str:
        """Task prefixes from Google's embeddings guide (gemini-embedding-2 has no task_type)."""
        text = text.strip() or " "
        return f"task: search result | query: {text}" if query else f"title: none | text: {text}"

    def _post(self, inputs: list[str]) -> list[list[float]]:
        body = json.dumps({"requests": [
            {"model": f"models/{self.model}", "content": {"parts": [{"text": t}]},
             "output_dimensionality": self.dimensions}
            for t in inputs
        ]}).encode("utf-8")
        req = urllib.request.Request(
            f"{self.base_url}/models/{self.model}:batchEmbedContents", data=body, method="POST",
            headers={"x-goog-api-key": self.api_key, "Content-Type": "application/json"},
        )
        for attempt in range(self.max_retries + 1):
            try:
                with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                    payload = json.load(resp)
                break
            except urllib.error.HTTPError as exc:
                if exc.code not in (429, 500, 502, 503, 504) or attempt == self.max_retries:
                    detail = exc.read().decode("utf-8", "replace")[:500]
                    raise EmbeddingError(f"Gemini embeddings failed: HTTP {exc.code}: {detail}") from exc
            except urllib.error.URLError as exc:
                if attempt == self.max_retries:
                    raise EmbeddingError(f"Gemini embeddings failed: {exc.reason}") from exc
            time.sleep(min(2 ** attempt, 30))
        vectors = [e["values"] for e in payload.get("embeddings", [])]
        if len(vectors) != len(inputs) or any(len(v) != self.dimensions for v in vectors):
            raise EmbeddingError("Gemini returned an unexpected number or size of embeddings")
        # gemini-embedding-2 renormalizes truncated vectors; normalizing again is a
        # no-op there and keeps cosine scores right for gemini-embedding-001.
        return [l2_normalize(v) for v in vectors]

    def embed(self, texts: Sequence[str], *, query: bool = False) -> list[list[float]]:
        inputs = [self.format_text(t, query=query) for t in texts]
        out: list[list[float]] = []
        for i in range(0, len(inputs), self.batch_size):
            out += self._post(inputs[i:i + self.batch_size])
        return out


def embedder_from_env(env: dict[str, str] | None = None) -> Embedder:
    """`EMBEDDING_PROVIDER=gemini|hashing`. Unset: Gemini when `GEMINI_API_KEY` is set, else hashing."""
    env = dict(os.environ) if env is None else env
    dims = int(env.get("EMBEDDING_DIMENSIONS") or DEFAULT_DIMENSIONS)
    key = gemini_api_key(env)
    provider = (env.get("EMBEDDING_PROVIDER") or ("gemini" if key else "hashing")).lower()
    if provider == "gemini":
        return GeminiEmbedder(key, dimensions=dims, model=env.get("EMBEDDING_MODEL") or GEMINI_MODEL,
                              base_url=env.get("GEMINI_BASE_URL"))
    if provider == "hashing":
        return HashingEmbedder(dims)
    raise ValueError(f"Unknown EMBEDDING_PROVIDER {provider!r} (use 'gemini' or 'hashing')")
