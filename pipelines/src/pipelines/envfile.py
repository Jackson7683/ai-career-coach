"""Load the repo's `.env` and `.env.local` into `os.environ` for local scripts.

Both files are gitignored. Secrets (`GEMINI_API_KEY` / `GOOGLE_API_KEY`, ...)
may live in either; `.env.local` wins over `.env`, and variables already set in
the shell win over both, so `FOO=x uv run ...` still overrides. The Docker
stack reads the same two files (see `infra/docker-compose.yml`).

Supports `KEY=value`, `export KEY=value`, comments, blank lines and single or
double quotes around the value. No variable expansion.
"""

from __future__ import annotations

import os
import re
from collections.abc import MutableMapping
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]
_LINE_RE = re.compile(r"^\s*(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*?)\s*$")


def parse_env_file(path: Path) -> dict[str, str]:
    out: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        m = _LINE_RE.match(line)
        if not m:
            continue
        key, value = m.groups()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "'\"":
            value = value[1:-1]
        elif " #" in value:
            value = value.split(" #", 1)[0].rstrip()  # inline comment after an unquoted value
        out[key] = value
    return out


def load_env_files(root: Path | None = None, environ: MutableMapping[str, str] | None = None,
                   names: tuple[str, ...] = (".env", ".env.local")) -> list[Path]:
    """Set variables from `root/.env` then `root/.env.local` that the environment doesn't already have.

    Empty values in the files are skipped, so a blank `GEMINI_API_KEY=` copied
    from `.env.example` never hides a real key. Returns the files read.
    """
    root = REPO_ROOT if root is None else root
    environ = os.environ if environ is None else environ
    merged: dict[str, str] = {}
    read = []
    for name in names:
        path = root / name
        if path.is_file():
            merged.update({k: v for k, v in parse_env_file(path).items() if v != ""})
            read.append(path)
    for key, value in merged.items():
        if not environ.get(key):
            environ[key] = value
    return read
