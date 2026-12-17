"""P2-6 baseline: score the golden dataset and log the result.

    uv run python scripts/run_golden_baseline.py               # embedder from env (Gemini with a key, else hashing)
    uv run python scripts/run_golden_baseline.py --rerank      # add the bge reranker (needs api[rerank] + model files)
    uv run python scripts/run_golden_baseline.py --write       # also save evals/golden_dataset/baseline_<provider>[_rerank].json

Uses the 100 cached JDs (`scripts/fetch_golden_jds.py`) and falls back to the 5
committed samples for any that aren't cached.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import UTC, datetime

from evals.golden import ROOT, run_baseline
from pipelines.envfile import load_env_files
from pipelines.vectors import embedder_from_env


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--rerank", action="store_true")
    parser.add_argument("--write", action="store_true")
    args = parser.parse_args()
    load_env_files()
    embedder = embedder_from_env()
    reranker = None
    if args.rerank:
        from api.retrieval import reranker_from_env
        reranker = reranker_from_env({"RERANKER_PROVIDER": "bge"})
    report = run_baseline(embedder, reranker)
    report = {"run_at": datetime.now(UTC).isoformat(timespec="seconds"), "embedder": embedder.model, **report}
    for row in report["excludes"]["rows"]:
        row.pop("text", None)  # keep the log short
    print(json.dumps({k: v for k, v in report.items() if k != "career_goals"}, indent=1)[:6000])
    print(json.dumps(report["career_goals"]["by_case"], indent=1))
    if args.write:
        name = ("baseline_" + ("gemini" if "gemini" in embedder.model else "hashing")
                + ("_rerank" if reranker is not None else "") + ".json")  # never overwrite the plain baseline
        (ROOT / name).write_text(json.dumps(report, indent=1) + "\n", encoding="utf-8")
        print(f"wrote {ROOT / name}")
    ex = report["excludes"]
    return 1 if ex["text_failures"] or ex["leak_cases_after_guard"] else 0


if __name__ == "__main__":
    sys.exit(main())
