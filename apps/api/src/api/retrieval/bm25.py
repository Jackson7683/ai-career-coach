"""Sparse retrieval: Okapi BM25 over chunk texts.

The dense channel finds bullets that say the same thing in other words; this
channel catches exact, rare domain tokens (`Sybase`, `eBPF`, `FIX protocol`,
`CUDA`, `C#`) that embeddings tend to blur.

The tokenizer keeps the symbols that make tech names distinct (`c++`, `c#`,
`.net`, `node.js`, `ci/cd`), drops English stop words, and applies a light
suffix stemmer so `managed` / `managing` / `manages` meet. Scores use Okapi
BM25 with Lucene's non-negative IDF, `k1=1.2`, `b=0.75`.

`BM25Index` lives in memory. It is built from a vector store's chunk metadata
(`BM25Index.from_store`), which already holds every chunk's text, so the sparse
and dense channels always see the same chunks. Rebuild it after indexing;
building ~100k short chunks takes a few seconds. A Pinecone deployment would
swap this for sparse vectors on the same records.
"""

from __future__ import annotations

import math
import re
from collections import Counter
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

from pipelines.vectors.store import Metadata, VectorStore, _matches

# Words with symbols first (c++, c#, f#, .net, node.js, ci/cd, a/b, 24/7), then plain words.
_TOKEN_RE = re.compile(
    r"(?<![\w.])\.net\b"
    r"|[a-z0-9]+(?:[./][a-z0-9]+)+"
    r"|[a-z][a-z0-9]*(?:\+\+|#)"
    r"|[a-z0-9]+"
)

STOP_WORDS = frozenset("""
a about above across after again against all also am an and any are as at be because been before being
below between both but by can could did do does doing down during each either etc few for from further
had has have having he her here hers him his how i if in into is it its itself just me more most my
no nor not of off on once only or other our ours out over own per same she should so some such than
that the their theirs them then there these they this those through to too under until up upon us
very via was we were what when where which while who whom why will with within without would you
your yours
""".split())


def _stem(word: str) -> str:
    """Tiny suffix stripper, so `managed` / `managing` / `manages` / `manager` meet.

    Leaves short words and tokens with digits or symbols alone. A final `e` is
    dropped from every stem (`manage` -> `manag`), which makes base forms and
    inflected forms agree without a dictionary.
    """
    if len(word) <= 4 or not word.isalpha():
        return word
    stem = word
    for suffix, keep in (("ational", "ate"), ("ization", "ize"), ("ations", "ate"), ("ation", "ate"),
                         ("ments", ""), ("ment", ""), ("ingly", ""), ("ings", ""), ("ing", ""),
                         ("edly", ""), ("ies", "y"), ("ied", "y"), ("ers", ""), ("er", ""), ("ed", ""),
                         ("es", ""), ("s", "")):
        if not word.endswith(suffix) or len(word) - len(suffix) < 3:
            continue
        if suffix == "s" and word.endswith(("ss", "us", "is")):
            break
        if suffix == "es" and not word[:-2].endswith(("s", "x", "z", "ch", "sh")):
            stem = word[:-1]  # services -> service, tables -> table
            break
        stem = word[: -len(suffix)] + keep
        if suffix in ("ing", "ed", "er") and len(stem) >= 4 and stem[-1] == stem[-2] and stem[-1] not in "lsz":
            stem = stem[:-1]  # running -> runn -> run
        break
    if len(stem) > 4 and stem.endswith("e"):
        stem = stem[:-1]
    return stem


def tokenize(text: str) -> list[str]:
    """Lower-case, keep tech symbols, drop stop words, stem."""
    out = []
    for tok in _TOKEN_RE.findall(text.lower()):
        tok = tok.rstrip(".")
        if not tok or tok in STOP_WORDS:
            continue
        out.append(_stem(tok))
    return out


@dataclass(frozen=True)
class SparseMatch:
    id: str
    score: float
    metadata: Metadata = field(default_factory=dict)


class BM25Index:
    def __init__(self, k1: float = 1.2, b: float = 0.75) -> None:
        self.k1 = k1
        self.b = b
        self._tf: dict[str, Counter[str]] = {}
        self._len: dict[str, int] = {}
        self._meta: dict[str, Metadata] = {}
        self._df: Counter[str] = Counter()
        self._postings: dict[str, set[str]] = {}
        self._total_len = 0

    def __len__(self) -> int:
        return len(self._tf)

    @classmethod
    def from_store(cls, store: VectorStore, namespace: str, filter: Mapping[str, Any] | None = None,
                   **kwargs: float) -> BM25Index:
        """Index every chunk the store holds in `namespace` (optionally filtered), keyed by chunk id."""
        index = cls(**kwargs)
        index.add_many((id_, meta.get("text", ""), meta) for id_, meta in store.scan(namespace, filter))
        return index

    def add(self, doc_id: str, text: str, metadata: Metadata | None = None) -> None:
        if doc_id in self._tf:
            self.remove(doc_id)
        tf = Counter(tokenize(text))
        self._tf[doc_id] = tf
        self._len[doc_id] = sum(tf.values())
        self._meta[doc_id] = dict(metadata or {})
        self._total_len += self._len[doc_id]
        for term in tf:
            self._df[term] += 1
            self._postings.setdefault(term, set()).add(doc_id)

    def add_many(self, docs: Iterable[tuple[str, str, Metadata | None]]) -> None:
        for doc_id, text, meta in docs:
            self.add(doc_id, text, meta)

    def remove(self, doc_id: str) -> None:
        tf = self._tf.pop(doc_id, None)
        if tf is None:
            return
        self._total_len -= self._len.pop(doc_id)
        self._meta.pop(doc_id, None)
        for term in tf:
            self._df[term] -= 1
            self._postings[term].discard(doc_id)
            if not self._df[term]:
                del self._df[term]
                del self._postings[term]

    def idf(self, term: str) -> float:
        n, df = len(self._tf), self._df.get(term, 0)
        return math.log(1 + (n - df + 0.5) / (df + 0.5)) if df else 0.0

    def query(self, text: str, top_k: int, filter: Mapping[str, Any] | None = None) -> list[SparseMatch]:
        """Top-K chunks by BM25. Chunks sharing no term with the query are never returned."""
        terms = Counter(tokenize(text))
        if not terms or not self._tf:
            return []
        avg_len = self._total_len / len(self._tf) or 1.0
        scores: dict[str, float] = {}
        for term, qtf in terms.items():
            idf = self.idf(term)
            if idf <= 0:
                continue
            for doc_id in self._postings.get(term, ()):
                f = self._tf[doc_id][term]
                norm = self.k1 * (1 - self.b + self.b * self._len[doc_id] / avg_len)
                # a term repeated in the query counts once per repeat, like Lucene's BooleanQuery
                scores[doc_id] = scores.get(doc_id, 0.0) + qtf * idf * f * (self.k1 + 1) / (f + norm)
        hits = [SparseMatch(i, s, self._meta[i]) for i, s in scores.items()
                if not filter or _matches(self._meta[i], filter)]
        hits.sort(key=lambda m: (-m.score, m.id))
        return hits[:top_k]
