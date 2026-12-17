"""Fetch the P2-6 golden job descriptions from the public ATS APIs into the local cache.

    uv run python scripts/fetch_golden_jds.py              # cache every pointer not cached yet
    uv run python scripts/fetch_golden_jds.py --select     # (re)pick postings from selection.json; rewrites jd_pointers.json
    uv run python scripts/fetch_golden_jds.py --extend     # add the `extension` batch (jd31..), keeping jd01..jd30
    uv run python scripts/fetch_golden_jds.py --check      # report pointers whose cached text differs or is missing
    uv run python scripts/fetch_golden_jds.py --export-clauses clauses.json   # requirement clauses, for annotation
    uv run python scripts/fetch_golden_jds.py --samples jd01,jd07              # copy cached JDs into samples/ (committed)

The cache (`evals/golden_dataset/.cache/`) is git-ignored: the repo is public and
holds only pointers plus 5 samples. Cached JDs are never re-downloaded, so a closed
posting keeps its text. Needs network access to the ATS APIs (Jie's Mac, not the cloud).
"""

from __future__ import annotations

import argparse
import json
import shutil
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

from evals.golden import (
    CACHE,
    POINTERS,
    SAMPLES,
    cache_path,
    clauses,
    description_sha256,
    load_extension,
    load_pointers,
    load_posting,
    load_selection,
    pick,
    pointer,
    save_pointers,
    save_posting,
)
from job_fetcher.connectors import ashby, greenhouse, lever

CONNECTORS = {"greenhouse": greenhouse, "lever": lever, "ashby": ashby}
PAUSE_S = 0.5  # be gentle with the public APIs


def _fill(target: int, entries: list, reserve: list, pointers: list[dict],
          taken: set[tuple[str, str]], taken_titles: set[tuple[str, str]]) -> None:
    """Append picks from `entries`, then from `reserve` until `target`, to `pointers` (caching each)."""
    boards: dict[tuple[str, str], list] = {}
    for entry in [*entries, *reserve]:
        if entry in reserve and len(pointers) >= target:
            break
        key = (entry.provider, entry.board)
        if key not in boards:
            print(f"fetching {entry.provider}/{entry.board} ...", flush=True)
            try:
                boards[key] = CONNECTORS[entry.provider].fetch_jobs(entry.board)
            except Exception as exc:  # noqa: BLE001 - report and carry on with the other boards
                print(f"  failed: {exc}", file=sys.stderr)
                boards[key] = []
            time.sleep(PAUSE_S)
        picked = pick(entry, boards[key], taken, taken_titles)
        if len(picked) < entry.count:
            print(f"  {entry.board} {list(entry.title_any)}: only {len(picked)} of {entry.count}", file=sys.stderr)
        for posting in picked[: max(0, target - len(pointers))] if entry in reserve else picked:
            jd_id = f"jd{len(pointers) + 1:02d}"
            save_posting(posting, cache_path(jd_id))
            pointers.append(pointer(jd_id, posting, entry.sector))
            print(f"  {jd_id}  {posting.company} | {posting.title}")


def select() -> int:
    target, entries, reserve = load_selection()
    pointers: list[dict] = []
    _fill(target, entries, reserve, pointers, set(), set())
    save_pointers(pointers, selected_at=datetime.now(UTC))
    print(f"{len(pointers)} JDs selected (target {target}); pointers written, text cached in {CACHE}")
    return 0 if len(pointers) >= target else 1


def extend() -> int:
    """Add the `extension` batch: existing pointers (and their labels) stay exactly as they are."""
    target, entries, reserve = load_extension()
    doc = json.loads(POINTERS.read_text(encoding="utf-8"))
    pointers = list(doc["jds"])
    first_new = len(pointers)
    if first_new >= target:
        print(f"already {first_new} JDs (target {target}); nothing to add")
        return 0
    taken = {(p["board"], p["job_id"]) for p in pointers}
    taken_titles = {(p["board"], p["title"].casefold().strip()) for p in pointers}
    _fill(target, entries, reserve, pointers, taken, taken_titles)
    save_pointers(pointers, selected_at=datetime.fromisoformat(doc["selected_at"]),
                  extended_at=datetime.now(UTC))
    print(f"{len(pointers) - first_new} JDs added, {len(pointers)} in all (target {target}); text cached in {CACHE}")
    return 0 if len(pointers) >= target else 1


def fetch_missing() -> int:
    missing = 0
    for p in load_pointers():
        path = cache_path(p["jd_id"])
        if path.is_file():
            continue
        try:
            posting = CONNECTORS[p["provider"]].fetch_job(p["board"], p["job_id"])
        except Exception as exc:  # noqa: BLE001
            print(f"{p['jd_id']}: not cached and can't be fetched ({exc})", file=sys.stderr)
            missing += 1
            continue
        if description_sha256(posting) != p["description_sha256"]:
            print(f"{p['jd_id']}: the posting changed since it was selected; caching the new text", file=sys.stderr)
        save_posting(posting, path)
        print(f"{p['jd_id']}: cached")
        time.sleep(PAUSE_S)
    return 1 if missing else 0


def check() -> int:
    bad = 0
    for p in load_pointers():
        posting = load_posting(p["jd_id"])
        if posting is None:
            print(f"{p['jd_id']}: missing (run without flags to fetch it)")
            bad += 1
        elif description_sha256(posting) != p["description_sha256"]:
            print(f"{p['jd_id']}: cached text differs from the selected version")
            bad += 1
    print("all JDs present and unchanged" if not bad else f"{bad} problem(s)")
    return 1 if bad else 0


def export_clauses(out: Path) -> int:
    rows = []
    for p in load_pointers():
        posting = load_posting(p["jd_id"])
        if posting is None:
            print(f"{p['jd_id']}: not cached, skipped", file=sys.stderr)
            continue
        rows.append({"jd_id": p["jd_id"], "company": p["company"], "title": p["title"], "sector": p["sector"],
                     "clauses": [{"chunk_id": c.chunk_id, "section": c.section, "text": c.text}
                                 for c in clauses(p["jd_id"], posting)]})
    out.write_text(json.dumps(rows, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"{sum(len(r['clauses']) for r in rows)} clauses from {len(rows)} JDs -> {out}")
    return 0


def copy_samples(ids: list[str]) -> int:
    SAMPLES.mkdir(parents=True, exist_ok=True)
    for jd_id in ids:
        src = cache_path(jd_id)
        if not src.is_file():
            print(f"{jd_id}: not cached", file=sys.stderr)
            return 1
        shutil.copyfile(src, SAMPLES / f"{jd_id}.json")
        print(f"{jd_id}: copied to {SAMPLES}")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--select", action="store_true", help="pick postings from selection.json")
    group.add_argument("--extend", action="store_true",
                       help="add the selection.json `extension` batch, keeping existing pointers")
    group.add_argument("--check", action="store_true", help="verify the cache against the pointers")
    group.add_argument("--export-clauses", type=Path, metavar="FILE", help="write requirement clauses as JSON")
    group.add_argument("--samples", metavar="IDS", help="comma-separated jd ids to copy into samples/")
    args = parser.parse_args()
    if args.select:
        return select()
    if args.extend:
        return extend()
    if args.check:
        return check()
    if args.export_clauses:
        return export_clauses(args.export_clauses)
    if args.samples:
        return copy_samples([s.strip() for s in args.samples.split(",") if s.strip()])
    return fetch_missing()


if __name__ == "__main__":
    sys.exit(main())
