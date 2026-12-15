"""Download bge-reranker-large (ONNX export, ~2.3 GB) for the hybrid search reranker.

    uv run python scripts/download_reranker.py [--dir PATH]

Default location: ~/.cache/ai-career-coach/models/bge-reranker-large, or
RERANKER_MODEL_DIR. Files come from BAAI's Hugging Face repo at a pinned commit.
"""

from __future__ import annotations

import argparse
from pathlib import Path

from pipelines.envfile import load_env_files
from api.retrieval.rerank import BGE_REVISION, default_model_dir, download_bge


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", type=Path, default=None)
    ap.add_argument("--revision", default=BGE_REVISION)
    args = ap.parse_args()
    load_env_files()  # picks up RERANKER_MODEL_DIR from .env / .env.local
    path = download_bge(args.dir or default_model_dir(), revision=args.revision)
    print(f"bge-reranker-large ready in {path}")


if __name__ == "__main__":
    main()
