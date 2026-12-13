"""Text embedders.

- `OpenAIEmbedder`: `text-embedding-3-large` shortened to 1536 dimensions
  (the API's `dimensions` parameter), as the blueprint specifies. Uses the
  REST API through the standard library so the base `pipelines` install, and
  the stock Airflow image, need no extra package. Needs `OPENAI_API_KEY`.
- `HashingEmbedder`: deterministic, offline feature hashing of words and word
  pairs. It is a lexical stand-in for tests, CI and local runs without a key,
  not a semantic model. Its vectors live under their own model name, so they
  are never compared with OpenAI vectors.

`embedder_from_env()` picks one from `EMBEDDING_PROVIDER` (`openai` | `hashing`).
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
OPENAI_MODEL = "text-embedding-3-large"


@runtime_checkable
class Embedder(Protocol):
    model: str          # stored with every vector; queries only match vectors of the same model
    dimensions: int

    def embed(self, texts: Sequence[str]) -> list[list[float]]: ...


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

    def embed(self, texts: Sequence[str]) -> list[list[float]]:
        return [self._vector(t) for t in texts]


class EmbeddingError(RuntimeError):
    pass


class OpenAIEmbedder:
    """OpenAI embeddings API (`POST /v1/embeddings`), batched, with retry on 429 and 5xx."""

    def __init__(self, api_key: str | None = None, *, model: str = OPENAI_MODEL,
                 dimensions: int = DEFAULT_DIMENSIONS, base_url: str | None = None,
                 batch_size: int = 256, max_retries: int = 5, timeout: float = 60.0) -> None:
        self.api_key = api_key or os.environ.get("OPENAI_API_KEY")
        if not self.api_key:
            raise EmbeddingError("OPENAI_API_KEY is not set (put it in .env.local)")
        self.model = model
        self.dimensions = dimensions
        self.base_url = (base_url or os.environ.get("OPENAI_BASE_URL") or "https://api.openai.com/v1").rstrip("/")
        self.batch_size = batch_size
        self.max_retries = max_retries
        self.timeout = timeout

    def _post(self, inputs: list[str]) -> list[list[float]]:
        body = json.dumps({"model": self.model, "input": inputs, "dimensions": self.dimensions,
                           "encoding_format": "float"}).encode("utf-8")
        req = urllib.request.Request(
            f"{self.base_url}/embeddings", data=body, method="POST",
            headers={"Authorization": f"Bearer {self.api_key}", "Content-Type": "application/json"},
        )
        for attempt in range(self.max_retries + 1):
            try:
                with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                    payload = json.load(resp)
                break
            except urllib.error.HTTPError as exc:
                if exc.code not in (429, 500, 502, 503, 504) or attempt == self.max_retries:
                    detail = exc.read().decode("utf-8", "replace")[:500]
                    raise EmbeddingError(f"OpenAI embeddings failed: HTTP {exc.code}: {detail}") from exc
            except urllib.error.URLError as exc:
                if attempt == self.max_retries:
                    raise EmbeddingError(f"OpenAI embeddings failed: {exc.reason}") from exc
            time.sleep(min(2 ** attempt, 30))
        data = sorted(payload["data"], key=lambda d: d["index"])
        vectors = [d["embedding"] for d in data]
        if len(vectors) != len(inputs) or any(len(v) != self.dimensions for v in vectors):
            raise EmbeddingError("OpenAI returned an unexpected number or size of embeddings")
        return vectors

    def embed(self, texts: Sequence[str]) -> list[list[float]]:
        out: list[list[float]] = []
        for i in range(0, len(texts), self.batch_size):
            # The API rejects empty strings.
            out += self._post([t if t.strip() else " " for t in texts[i:i + self.batch_size]])
        return out


def embedder_from_env(env: dict[str, str] | None = None) -> Embedder:
    """`EMBEDDING_PROVIDER=openai|hashing`. Unset: OpenAI when `OPENAI_API_KEY` is set, else hashing."""
    env = dict(os.environ) if env is None else env
    dims = int(env.get("EMBEDDING_DIMENSIONS") or DEFAULT_DIMENSIONS)
    provider = (env.get("EMBEDDING_PROVIDER") or ("openai" if env.get("OPENAI_API_KEY") else "hashing")).lower()
    if provider == "openai":
        return OpenAIEmbedder(env.get("OPENAI_API_KEY"), dimensions=dims,
                              model=env.get("EMBEDDING_MODEL") or OPENAI_MODEL, base_url=env.get("OPENAI_BASE_URL"))
    if provider == "hashing":
        return HashingEmbedder(dims)
    raise ValueError(f"Unknown EMBEDDING_PROVIDER {provider!r} (use 'openai' or 'hashing')")
