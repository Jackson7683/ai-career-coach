"""Run dbt or MetricFlow against the P2-5 semantic layer (ontology/semantic_layer).

    uv sync --all-packages --group semantic                # once: installs dbt + MetricFlow
    npm run metrics -- dbt build                           # build the views in the `semantic` schema
    npm run metrics -- mf validate-configs                 # check semantic models and metrics
    npm run metrics -- mf query --metrics remote_hybrid_ratio --group-by posting__industry_sector
    npm run metrics -- mf query --metrics top_missing_skills_30d --group-by skill__skill_name,metric_time__day

Loads `.env` / `.env.local` (Postgres credentials), points dbt at the profiles.yml in the
project folder and runs the tool from there, so nobody needs to `cd` or export anything.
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
    return subprocess.call([exe, *args], cwd=PROJECT_DIR, env=env)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
