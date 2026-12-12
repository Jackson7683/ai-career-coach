"""Fetch live sample responses from the public ATS APIs and normalize them.

    uv run python scripts/fetch_ats_samples.py            # live: hits Greenhouse, Lever, Ashby
    uv run python scripts/fetch_ats_samples.py --offline  # re-normalize the committed raw samples

Live mode writes the full raw responses and the normalized JobPosting JSON to
mcp_servers/job_fetcher/samples/live/ (git-ignored, the files are large).
Offline mode writes mcp_servers/job_fetcher/samples/normalized/ from samples/raw/.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from job_fetcher.connectors import ashby, greenhouse, lever
from job_fetcher.http import make_client

SAMPLES = Path(__file__).resolve().parents[1] / "mcp_servers" / "job_fetcher" / "samples"
DEFAULT_BOARDS = {"greenhouse": "stripe", "lever": "palantir", "ashby": "linear"}


def _write(path: Path, data: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"wrote {path.relative_to(SAMPLES.parents[2])}")


def _normalized(postings: list) -> list[dict]:
    return [p.model_dump(mode="json", exclude={"fetched_at"}) for p in postings]


def live(limit: int, boards: dict[str, str]) -> None:
    out = SAMPLES / "live"
    with make_client() as client:
        gh = greenhouse.fetch_raw(boards["greenhouse"], client)
        _write(out / f"greenhouse_{boards['greenhouse']}_raw.json", gh)
        _write(out / f"greenhouse_{boards['greenhouse']}_normalized.json",
               _normalized([greenhouse.normalize(j, boards["greenhouse"]) for j in gh["jobs"][:limit]]))

        lv = lever.fetch_raw(boards["lever"], client)
        _write(out / f"lever_{boards['lever']}_raw.json", lv)
        _write(out / f"lever_{boards['lever']}_normalized.json",
               _normalized([lever.normalize(j, boards["lever"]) for j in lv[:limit]]))

        ab = ashby.fetch_raw(boards["ashby"], client)
        _write(out / f"ashby_{boards['ashby']}_raw.json", ab)
        _write(out / f"ashby_{boards['ashby']}_normalized.json",
               _normalized([ashby.normalize(j, boards["ashby"]) for j in ab["jobs"][:limit]]))
    print(f"Greenhouse: {len(gh['jobs'])} jobs, Lever: {len(lv)}, Ashby: {len(ab['jobs'])}")


def offline() -> None:
    raw, out = SAMPLES / "raw", SAMPLES / "normalized"
    gh = json.loads((raw / "greenhouse_stripe_job_8138044.json").read_text())
    _write(out / "greenhouse_stripe_job_8138044.json", _normalized([greenhouse.normalize(gh, "stripe")])[0])
    lv = json.loads((raw / "lever_palantir_postings_limit1.json").read_text())
    _write(out / "lever_palantir_posting.json", _normalized([lever.normalize(lv[0], "palantir")])[0])
    ab = json.loads((raw / "ashby_linear_job_board.json").read_text())
    _write(out / "ashby_linear_job.json", _normalized([ashby.normalize(ab["jobs"][0], "linear")])[0])


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--offline", action="store_true", help="normalize committed raw samples, no network")
    ap.add_argument("--limit", type=int, default=5, help="postings per board in the normalized output")
    for name, default in DEFAULT_BOARDS.items():
        ap.add_argument(f"--{name}", default=default, help=f"{name} board (default: {default})")
    args = ap.parse_args()
    if args.offline:
        offline()
    else:
        live(args.limit, {n: getattr(args, n) for n in DEFAULT_BOARDS})


if __name__ == "__main__":
    main()
