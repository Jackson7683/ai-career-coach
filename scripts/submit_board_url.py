"""Queue a pasted job / board URL for the next company_discovery run.

    uv run python scripts/submit_board_url.py https://job-boards.greenhouse.io/stripe/jobs/123 [--company "Stripe"]

Connects to DATABASE_URL from `.env` (the Docker stack's Postgres). Only hosted
Greenhouse / Lever / Ashby URLs are accepted.
"""

from __future__ import annotations

import argparse
import os
import sys
from datetime import UTC, datetime

import psycopg

from pipelines.envfile import load_env_files
from pipelines.registry import submit_board_url
from pipelines.warehouse import apply_schema

DEFAULT_DSN = "postgresql://coach:coach_local_pw@localhost:5432/career_coach"


def main() -> int:
    load_env_files()
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("url")
    parser.add_argument("--company", help="Company name, if the board token isn't it")
    args = parser.parse_args()
    with psycopg.connect(os.environ.get("DATABASE_URL", DEFAULT_DSN)) as conn:
        apply_schema(conn)
        try:
            sub = submit_board_url(conn, args.url, datetime.now(UTC), args.company)
        except ValueError as exc:
            print(f"Rejected: {exc}", file=sys.stderr)
            return 2
        conn.commit()
    print(f"Queued {sub.board.label()}; the next company_discovery run checks it.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
