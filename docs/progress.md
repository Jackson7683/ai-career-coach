# Progress log

Newest entry at the bottom. Append one entry each time you finish a piece of work.

## Format

```
### YYYY-MM-DD — <agent/session>
- **Changed:** what was done (link PRs/commits)
- **Next:** what should happen next
- **Open decisions:** anything waiting on Jie or another agent
```

## Log

### 2026-12-11 — Claude (claude.ai project thread)
- **Changed:** Initial repo setup: added `CLAUDE.md` (purpose, collaboration rules, empty stack/conventions/ownership sections), this progress log, and a `docs/handover.md` placeholder.
- **Next:** Jie adds Gemini's handover to `docs/handover.md`; then fill in Stack, Conventions and Ownership in `CLAUDE.md` and plan the first scaffold.
- **Open decisions:** Tech stack, architecture, hosting/deployment.

### 2026-12-11 — Claude Code (Jie's local VS Code)
- **Changed:** Pushed the local scaffold: `docs/BLUEPRINT.md` (architecture & build blueprint), `tasks.md`, uv Python project (`pyproject.toml`, `uv.lock`, Intel-Mac wheel-only config), `scripts/sync_tasks_to_sheet.py`. Merged the stack layout and hard engineering rules into `CLAUDE.md`.
- **Next:** Fill in `docs/ARCHITECTURE.md` and `README.md` (currently empty); start the monorepo scaffold per `CLAUDE.md` Stack section.
- **Open decisions:** Whether `docs/BLUEPRINT.md` serves as Gemini's handover or `docs/handover.md` still gets its own content.

### 2026-12-11 — Claude (claude.ai project thread)
- **Changed:** Synced `main` with remote (ff3a6db), created branch `claude/project-thread-onyr3w`, ran `uv sync --locked`: the 2 declared deps (`google-api-python-client`, `google-auth`) and their transitive deps installed on Python 3.13; `uv.lock` unchanged; `main.py` runs and `scripts/sync_tasks_to_sheet.py` compiles.
- **Next:** P1-1 (monorepo + Docker stack). The stack deps (FastAPI, LangGraph, Airflow, React, etc.) are not declared yet; they get added as part of P1-1.
- **Open decisions:** Remote has both `main` and `master` at the same commit; pick one and delete the other. `sync_tasks_to_sheet.py` defaults to `TASKS.md` but the file is `tasks.md` (works on macOS, fails on Linux/CI).

### 2026-12-11 — Claude (claude.ai project thread)
- **Changed:** P1-1 on `feature/p1-1-monorepo-docker-stack`: Turborepo + npm workspace (`apps/web`, React 18 + TS + Vite), uv workspace members (`apps/api`, `pipelines`, `mcp_servers/{job_fetcher,resume_parser,ats_scorer}`, `evals`), `ontology/` dirs, `infra/docker-compose.yml` (Postgres+pgvector, Neo4j, Redis, LocalStack S3, Airflow 3.1.8) with healthchecks, `.env.example`, setup + conventions in `CLAUDE.md`. Verified `docker compose up --wait`: all 5 healthy in ~50s. `sync_tasks_to_sheet.py` now defaults to `tasks.md`.
- **Next:** Jie reviews/merges the PR and runs the stack on the Intel Mac; then P1-2 (`mcp-job-fetcher`) and P2-1 (Neo4j schema) can start.
- **Decided (Jie):** replaced global uv `no-build = true` with a `no-build-package` list of heavy native libs; workspace members are now installable packages.
- **Open decisions:** Google Sheet sync needs `GOOGLE_SERVICE_ACCOUNT_JSON` in the cloud environment. Delete stale remote branches (`master`, `claude/project-thread-*`).

### 2026-12-12 — Claude (claude.ai project thread)
- **Changed:** P1-2 on `feature/p1-2-ats-connectors`: `JobPosting` schema + stdlib HTML-to-text sanitizer in `pipelines/src/pipelines/transform/` (Jie's call, 2026-12-12); `mcp_servers/job_fetcher` has Greenhouse / Lever / Ashby connectors (public JSON APIs, httpx), manual JD input (known ATS URLs routed to their APIs, other URLs fetched once as plain HTTP, PDFs via `pypdf`; LinkedIn/Indeed/Glassdoor and private addresses refused), and an MCP server (`uv run mcp-job-fetcher`, mcp 2.x `MCPServer`) with 5 tools. Sample API responses + normalized output in `mcp_servers/job_fetcher/samples/`; `mcp_servers/job_fetcher/scripts/fetch_ats_samples.py` re-fetches them live. 25 pytest tests (`uv run pytest`), all offline.
- **Next:** Jie runs `uv run python mcp_servers/job_fetcher/scripts/fetch_ats_samples.py` locally to check the live APIs, reviews the PR. Then P1-3 (dedup fingerprint, PII masking, `<untrusted_job_description>` framing) builds on `JobPosting.description_text`.
- **Open decisions:** Sheet sync not run from the cloud (no Google credentials): Jie runs `scripts/sync_tasks_to_sheet.py` locally for P1-2 `[~]`. Cloud sessions can't reach the ATS hosts directly (proxy allowlist); samples were captured through a browser.
