"""P2-6 golden dataset: 30 real public job descriptions, kept out of the public repo.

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


def _job_id_order(posting: JobPosting) -> tuple[int, str]:
    sid = posting.source_job_id
    return (int(sid), "") if sid.isdigit() else (0, sid)


def pick(entry: SelectionEntry, postings: list[JobPosting], taken: set[tuple[str, str]]) -> list[JobPosting]:
    """The entry's postings: matching title, not taken by an earlier entry, lowest job id first.

    Several postings of one requisition (same title, other cities) count once.
    """
    out, titles = [], set()
    for p in sorted(postings, key=_job_id_order):
        key = (entry.board, p.source_job_id)
        if key in taken or not entry.matches(p.title) or p.title.casefold().strip() in titles:
            continue
        if not p.description_text.strip():
            continue
        out.append(p)
        titles.add(p.title.casefold().strip())
        taken.add(key)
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


def save_pointers(pointers: list[dict[str, Any]], path: Path = POINTERS, *, selected_at: datetime) -> None:
    doc = {
        "_comment": "P2-6 golden JDs: pointers only, the text lives in the git-ignored .cache/jds/ "
                    "(scripts/fetch_golden_jds.py) or, for 5 of them, in samples/.",
        "selected_at": selected_at.isoformat(timespec="seconds"),
        "jds": pointers,
    }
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
