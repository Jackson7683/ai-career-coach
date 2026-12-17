"""P2-6 golden dataset: 100 real public job descriptions, kept out of the public repo.

The repo holds pointers, not employer text (Jie, 2026-12-17):

- `golden_dataset/selection.json`: which boards and titles to sample.
- `golden_dataset/jd_pointers.json`: the chosen postings (provider, board, job id,
  URL, title, company, sector, fetch time, sha256 of the description).
- `golden_dataset/.cache/jds/<jd_id>.json`: the full `JobPosting`, git-ignored,
  filled by `scripts/fetch_golden_jds.py` on a machine that can reach the ATS
  APIs. Once cached a JD is frozen: postings close, the cache keeps the text.
- `golden_dataset/samples/<jd_id>.json`: 5 cached JDs committed as reference
  samples (same format), so the format and a slice of the eval run anywhere.

Requirement clauses are `chunk_job_posting` chunks with `doc_id = jd_id`, so a
clause is named by its chunk id (`jd03#<hash>`) without quoting its text.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

from pipelines.transform import JobPosting
from pipelines.vectors.chunking import Chunk, chunk_job_posting

ROOT = Path(__file__).resolve().parents[2] / "golden_dataset"
SELECTION = ROOT / "selection.json"
POINTERS = ROOT / "jd_pointers.json"
CACHE = ROOT / ".cache" / "jds"
SAMPLES = ROOT / "samples"


@dataclass(frozen=True)
class SelectionEntry:
    provider: str
    board: str
    sector: str
    count: int
    title_any: tuple[str, ...]
    title_none: tuple[str, ...] = ()

    def matches(self, title: str) -> bool:
        t = title.casefold()
        return any(k in t for k in self.title_any) and not any(k in t for k in self.title_none)


def _entries(rows: list[dict[str, Any]]) -> list[SelectionEntry]:
    return [SelectionEntry(e["provider"], e["board"], e["sector"], int(e["count"]),
                           tuple(k.casefold() for k in e["title_any"]),
                           tuple(k.casefold() for k in e.get("title_none", ())))
            for e in rows]


def load_selection(path: Path = SELECTION) -> tuple[int, list[SelectionEntry], list[SelectionEntry]]:
    """(target, entries, reserve entries that fill any shortfall in order)."""
    data = json.loads(path.read_text(encoding="utf-8"))
    return int(data["target"]), _entries(data["entries"]), _entries(data.get("reserve", []))


def load_extension(path: Path = SELECTION) -> tuple[int, list[SelectionEntry], list[SelectionEntry]]:
    """The second batch: (target total, entries, reserve). Existing pointers stay as they are."""
    data = json.loads(path.read_text(encoding="utf-8"))["extension"]
    return int(data["target"]), _entries(data["entries"]), _entries(data.get("reserve", []))


def _job_id_order(posting: JobPosting) -> tuple[int, str]:
    sid = posting.source_job_id
    return (int(sid), "") if sid.isdigit() else (0, sid)


def pick(entry: SelectionEntry, postings: list[JobPosting], taken: set[tuple[str, str]],
         taken_titles: set[tuple[str, str]] | None = None) -> list[JobPosting]:
    """The entry's postings: matching title, not taken by an earlier entry, lowest job id first.

    Several postings of one requisition (same title, other cities) count once, also
    across entries when `taken_titles` (board, casefolded title) is passed.
    """
    out, titles = [], {t for b, t in (taken_titles or ()) if b == entry.board}
    for p in sorted(postings, key=_job_id_order):
        key = (entry.board, p.source_job_id)
        if key in taken or not entry.matches(p.title) or p.title.casefold().strip() in titles:
            continue
        if not p.description_text.strip():
            continue
        out.append(p)
        titles.add(p.title.casefold().strip())
        taken.add(key)
        if taken_titles is not None:
            taken_titles.add((entry.board, p.title.casefold().strip()))
        if len(out) == entry.count:
            break
    return out


def description_sha256(posting: JobPosting) -> str:
    return hashlib.sha256(posting.description_text.encode("utf-8")).hexdigest()


def pointer(jd_id: str, posting: JobPosting, sector: str) -> dict[str, Any]:
    return {
        "jd_id": jd_id,
        "provider": posting.source.value,
        "board": posting.board,
        "job_id": posting.source_job_id,
        "url": str(posting.job_url) if posting.job_url else None,
        "company": posting.company,
        "title": posting.title,
        "sector": sector,
        "fetched_at": posting.fetched_at.isoformat(timespec="seconds"),
        "description_sha256": description_sha256(posting),
    }


def load_pointers(path: Path = POINTERS) -> list[dict[str, Any]]:
    return json.loads(path.read_text(encoding="utf-8"))["jds"]


def save_pointers(pointers: list[dict[str, Any]], path: Path = POINTERS, *, selected_at: datetime,
                  extended_at: datetime | None = None) -> None:
    doc: dict[str, Any] = {
        "_comment": "P2-6 golden JDs: pointers only, the text lives in the git-ignored .cache/jds/ "
                    "(scripts/fetch_golden_jds.py) or, for 5 of them, in samples/.",
        "selected_at": selected_at.isoformat(timespec="seconds"),
    }
    if extended_at is not None:
        doc["extended_at"] = extended_at.isoformat(timespec="seconds")
    doc["jds"] = pointers
    path.write_text(json.dumps(doc, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def cache_path(jd_id: str, cache: Path = CACHE) -> Path:
    return cache / f"{jd_id}.json"


def save_posting(posting: JobPosting, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(posting.model_dump_json(indent=2) + "\n", encoding="utf-8")


def load_posting(jd_id: str, *, cache: Path = CACHE, samples: Path = SAMPLES) -> JobPosting | None:
    """The cached JD, else the committed sample, else None."""
    for path in (cache_path(jd_id, cache), samples / f"{jd_id}.json"):
        if path.is_file():
            return JobPosting.model_validate_json(path.read_text(encoding="utf-8"))
    return None


def clauses(jd_id: str, posting: JobPosting) -> list[Chunk]:
    """Requirement clauses of a golden JD; chunk ids are `<jd_id>#<hash>`."""
    return chunk_job_posting(posting, jd_id)


# --- annotations and baseline ------------------------------------------------------

CASES = ROOT / "prod_cases.json"
CANDIDATES = ROOT / "candidates.json"
SEED_CQL = Path(__file__).resolve().parents[3] / "ontology" / "cypher" / "seed_transferability.cql"


def load_cases(path: Path = CASES) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def load_candidates(path: Path = CANDIDATES) -> list[dict[str, Any]]:
    return json.loads(path.read_text(encoding="utf-8"))["candidates"]


def clause_texts(jd_ids: set[str], **kw: Path) -> tuple[dict[str, str], list[str]]:
    """chunk id -> clause text for the JDs available locally, and the jd ids that aren't."""
    texts, missing = {}, []
    for jd_id in sorted(jd_ids):
        posting = load_posting(jd_id, **kw)
        if posting is None:
            missing.append(jd_id)
            continue
        texts.update({c.chunk_id: c.text for c in clauses(jd_id, posting)})
    return texts, missing


def bench_dataset(cases: dict[str, Any], candidates: list[dict[str, Any]], texts: dict[str, str]) -> dict[str, Any]:
    """The retrieval cases in `evals.retrieval_bench` format, for the JDs whose text is available.

    A clause whose chunk id no longer exists (the cached text changed) raises, rather than
    silently scoring a different question.
    """
    jds: dict[str, dict[str, Any]] = {}
    for case in cases["retrieval"]:
        jd = case["jd_id"]
        if not any(cid.startswith(f"{jd}#") for cid in texts):
            continue
        if case["chunk_id"] not in texts:
            raise KeyError(f"{case['case_id']}: clause {case['chunk_id']} not found in {jd}'s text")
        jds.setdefault(jd, {"jd_id": jd, "requirements": []})["requirements"].append(
            {"clause": texts[case["chunk_id"]], "relevant": case["relevant"], "type": case["type"],
             "case_id": case["case_id"], "sector": case["sector"]})
    return {"candidates": candidates, "jds": list(jds.values())}


def seed_archetypes(path: Path = SEED_CQL) -> list[tuple[str, str]]:
    """(role archetype title, career track name) pairs from the seed graph file, no database needed."""
    import re

    text = path.read_text(encoding="utf-8")
    tracks = dict(re.findall(r'\{id: "(track_\w+)", name: "([^"]+)"', text))
    return [(title, tracks[track])
            for title, track in re.findall(r'\{id: "ra_\w+", title: "([^"]+)", sector: "\w+", track: "(track_\w+)"', text)]


def career_goal_report(cases: dict[str, Any], pointers: list[dict[str, Any]],
                       archetypes: list[tuple[str, str]]) -> dict[str, Any]:
    """Does title -> archetype -> track mapping (`ats_scorer.runs.best_track`) put each goal's JDs on its track?"""
    from api.graph.profile import CareerGoal
    from ats_scorer.runs import best_track

    predicted = {p["jd_id"]: best_track(p["title"], archetypes) for p in pointers}
    rows = {}
    for case in cases["career_goals"]:
        CareerGoal.model_validate(case["career_goal"])  # the abstract goal must be a valid P2-3 goal
        expected = set(case["on_track_jds"])
        got = {jd for jd, track in predicted.items() if track == case["track"]}
        hit = len(expected & got)
        rows[case["case_id"]] = {
            "track": case["track"],
            "expected": len(expected),
            "predicted": len(got),
            "precision": hit / len(got) if got else (1.0 if not expected else 0.0),
            "recall": hit / len(expected) if expected else 1.0,
            "missed": sorted(expected - got),
            "extra": sorted(got - expected),
        }
    return {"by_case": rows, "track_by_jd": predicted}


def excludes_report(cases: dict[str, Any], candidates: list[dict[str, Any]], searcher_factory: Any) -> dict[str, Any]:
    """Adversarial EXCLUDES checks.

    - text: `find_excluded_mentions` must flag each excluded skill or alias in a draft
      sentence and leave the controls alone (cases marked `known_gap` are reported, not failed);
    - leak: the candidate's own top-3 bullets for a clause that asks for the excluded skill,
      before and after dropping bullets that name it. After the guard it must be 0.
    """
    from api.graph.excludes import Exclusion, ExclusionSet, find_excluded_mentions

    by_id = {c["candidate_id"]: c for c in candidates}
    text_rows, failures, known_gaps, leaks_before, leaks_after = [], 0, 0, 0, 0
    for case in cases["excludes"]:
        xset = ExclusionSet(case["candidate_id"], tuple(
            Exclusion(x["skill"], None, "profile", tuple(x["aliases"])) for x in case["exclusions"]))
        for t in case["texts"]:
            got = sorted({skill for skill, _ in find_excluded_mentions(t["text"], xset)})
            ok = got == sorted(t["expect"])
            if not ok and t.get("known_gap"):
                known_gaps += 1
            elif not ok:
                failures += 1
            text_rows.append({"case_id": case["case_id"], "text": t["text"], "expect": t["expect"], "got": got,
                              "ok": ok, "known_gap": t.get("known_gap")})
        if searcher_factory is not None and case.get("clause"):
            bullets = by_id[case["candidate_id"]]["bullets"]
            top = searcher_factory(case["candidate_id"])(case["clause"])[:3]
            texts = {b["bullet_id"]: b["text"] for b in bullets}
            named = [b for b in top if find_excluded_mentions(texts.get(b, ""), xset)]
            kept = [b for b in top if not find_excluded_mentions(texts.get(b, ""), xset)]
            leaks_before += bool(named)
            leaks_after += any(find_excluded_mentions(texts.get(b, ""), xset) for b in kept)
    return {"text_checks": len(text_rows), "text_failures": failures, "known_gaps": known_gaps,
            "leak_cases_before_guard": leaks_before, "leak_cases_after_guard": leaks_after, "rows": text_rows}


def run_baseline(embedder: Any, reranker: Any = None, *, cache: Path = CACHE, samples: Path = SAMPLES,
                 store: Any = None) -> dict[str, Any]:
    """Retrieval precision, gap checks, CareerGoal track mapping and EXCLUDES checks on whatever JDs are local."""
    import statistics

    from api.retrieval import HybridSearcher
    from pipelines.vectors import ChunkKind

    from evals.retrieval_bench import (
        offline_store,
        per_jd,
        precision_at,
        run_benchmark,
        summarize,
    )

    cases, candidates, pointers = load_cases(), load_candidates(), load_pointers()
    texts, missing = clause_texts({p["jd_id"] for p in pointers}, cache=cache, samples=samples)
    dataset = bench_dataset(cases, candidates, texts)
    store = store if store is not None else offline_store(embedder)
    results = run_benchmark(store, embedder, reranker, dataset=dataset)
    sector = {c["case_id"]: c["sector"] for c in cases["retrieval"]}
    case_of = {(r["jd_id"], texts[r["chunk_id"]]): r["case_id"] for r in cases["retrieval"] if r["chunk_id"] in texts}
    by_sector: dict[str, list[float]] = {}
    for r in results:
        by_sector.setdefault(sector[case_of[(r.jd_id, r.clause)]], []).append(precision_at(r.ranked["hybrid"], r.relevant, 3))

    searcher = HybridSearcher(store, embedder)

    def for_candidate(candidate_id: str):
        def search(clause: str) -> list[str]:
            hits = searcher.search(clause, ChunkKind.RESUME_BULLET, top_k=3, rerank=False,
                                   filter={"candidate_id": candidate_id})
            return [h.metadata.get("bullet_id", h.id) for h in hits]
        return search

    for case in cases["excludes"]:
        case["clause"] = texts.get(case["chunk_id"])
    gap_texts = [g for g in cases["gaps"] if g["chunk_id"] in texts]
    return {
        "jds_available": len(pointers) - len(missing),
        "jds_missing": missing,
        "retrieval": summarize(results, by_type=True),
        "retrieval_by_sector": {s: round(statistics.fmean(v), 3) for s, v in sorted(by_sector.items())},
        "retrieval_by_jd": {jd: round(v, 3) for jd, v in per_jd(results, "hybrid").items()},
        "gaps_checked": len(gap_texts),
        "career_goals": career_goal_report(cases, pointers, seed_archetypes()),
        "excludes": excludes_report(cases, candidates, for_candidate),
    }
