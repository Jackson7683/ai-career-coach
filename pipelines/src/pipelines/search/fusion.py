"""Reciprocal Rank Fusion (Cormack, Clarke & Buettcher, 2009).

    RRF(d) = sum over rankings m of 1 / (k + rank_m(d))

with 1-based ranks and `k = 60` (blueprint section 5). Only ranks matter, so the
BM25 and cosine scores, which live on unrelated scales, need no calibration.
A document missing from a ranking contributes nothing for it.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence

RRF_K = 60


def reciprocal_rank_fusion(rankings: Mapping[str, Sequence[str]], *, k: int = RRF_K
                           ) -> list[tuple[str, float, dict[str, int]]]:
    """Fuse named rankings of ids (best first).

    Returns `(id, rrf_score, {ranking_name: rank})` sorted by score, then by the
    best single rank, then by id, so ties break deterministically.
    """
    if k < 0:
        raise ValueError("k must be >= 0")
    scores: dict[str, float] = {}
    ranks: dict[str, dict[str, int]] = {}
    for name, ids in rankings.items():
        seen: set[str] = set()
        rank = 0
        for id_ in ids:
            if id_ in seen:  # a ranking lists each id once; ignore repeats
                continue
            seen.add(id_)
            rank += 1
            scores[id_] = scores.get(id_, 0.0) + 1.0 / (k + rank)
            ranks.setdefault(id_, {})[name] = rank
    fused = [(i, s, ranks[i]) for i, s in scores.items()]
    fused.sort(key=lambda t: (-t[1], min(t[2].values()), t[0]))
    return fused
