"""Run dbt or MetricFlow against the P2-5 semantic layer (ontology/semantic_layer).

    uv sync --all-packages --group semantic                # once: installs dbt + MetricFlow
    npm run metrics -- dbt build                           # build the views in the `semantic` schema
    npm run metrics -- mf validate-configs                 # check semantic models and metrics
    npm run metrics -- mf query --metrics remote_hybrid_ratio --group-by posting__industry_sector
    npm run metrics -- mf query --metrics top_missing_skills_30d --group-by skill__skill_name,metric_time__day

Loads `.env` / `.env.local` (Postgres credentials), points dbt at the profiles.yml in the
project folder and runs the tool from there, so nobody needs to `cd` or export anything.
Before `dbt build` / `dbt run` it applies the warehouse DDL (idempotent `CREATE ... IF NOT
EXISTS`), so tables added since the database was created (e.g. `fact_match_runs`) exist
before dbt builds views on them. Run `dbt build` before any `mf` command.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from pathlib import Path

from pipelines.envfile import load_env_files

REPO_ROOT = Path(__file__).resolve().parent.parent
PROJECT_DIR = REPO_ROOT / "ontology" / "semantic_layer"
TOOLS = ("dbt", "mf")


def main(argv: list[str]) -> int:
    if not argv or argv[0] not in TOOLS:
        print(__doc__)
        return 2
    tool, *args = argv
    exe = shutil.which(tool)
    if exe is None:
        print(f"`{tool}` not found: run `uv sync --all-packages --group semantic` first.", file=sys.stderr)
        return 2
    load_env_files()
    env = dict(os.environ)
    env.setdefault("DBT_PROFILES_DIR", str(PROJECT_DIR))
    env.setdefault("DBT_PROJECT_DIR", str(PROJECT_DIR))
    env.setdefault("DBT_SEND_ANONYMOUS_USAGE_STATS", "false")  # no telemetry (mf reads this too)
    if tool == "dbt" and args and args[0] in ("build", "run"):
        ensure_warehouse_schema(env)
    return subprocess.call([exe, *args], cwd=PROJECT_DIR, env=env)


def ensure_warehouse_schema(env: dict[str, str]) -> None:
    """Create any missing warehouse tables, with the same connection settings as profiles.yml."""
    import psycopg
    from pipelines.warehouse import apply_schema

    with psycopg.connect(
        host=env.get("POSTGRES_HOST", "localhost"), port=int(env.get("POSTGRES_PORT", "5432")),
        user=env.get("POSTGRES_USER", "coach"), password=env.get("POSTGRES_PASSWORD"),
        dbname=env.get("POSTGRES_DB", "career_coach"), connect_timeout=10,
    ) as conn:
        apply_schema(conn)
    print("Warehouse schema is up to date.", flush=True)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
