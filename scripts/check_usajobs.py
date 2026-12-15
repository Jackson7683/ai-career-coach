"""Check the USAJobs credentials and connector against the live API.

    uv run python scripts/check_usajobs.py [AGENCY_CODE]   # default VATA (Veterans Health Administration)

Reads USAJOBS_API_KEY and USAJOBS_EMAIL from `.env` / `.env.local`. Prints the
open-posting count and the first few normalized postings, and writes the raw
response to mcp_servers/job_fetcher/samples/live/ (git-ignored).
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

from job_fetcher.connectors import usajobs
from pipelines.envfile import load_env_files

OUT = Path(__file__).resolve().parents[1] / "mcp_servers" / "job_fetcher" / "samples" / "live"


def main() -> int:
    load_env_files()
    code = (sys.argv[1] if len(sys.argv) > 1 else "VATA").upper()
    if not usajobs.has_credentials():
        print("Set USAJOBS_API_KEY and USAJOBS_EMAIL in .env first.", file=sys.stderr)
        return 2
    print(f"{code}: {usajobs.search_count(code)} open postings")
    raw = usajobs.fetch_raw(code, limit=5)
    OUT.mkdir(parents=True, exist_ok=True)
    path = OUT / f"usajobs_{code.lower()}_raw.json"
    path.write_text(json.dumps(raw, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    for item in usajobs.items_from_raw(raw):
        p = usajobs.normalize(item, code)
        pay = p.compensation
        print(f"- {p.title} | {p.company} | {p.location} | {pay.min_amount if pay else None}-"
              f"{pay.max_amount if pay else None} {pay.interval if pay else ''} | {len(p.description_text)} chars")
    print(f"raw response: {path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
