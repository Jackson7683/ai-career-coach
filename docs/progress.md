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

### 2026-12-13 — Claude (claude.ai project thread)
- **Changed:** P1-3 on `feature/p1-3-dedup-pii-injection-scrubber`, all in `pipelines/src/pipelines/transform/`: `fingerprint.py` (SHA-256 over normalized company + title + description, source left out so cross-source copies dedup), `dedup.py` (`DedupStore` protocol + `InMemoryDedupStore`; a duplicate only updates `last_seen_at` and `frequency_index`; docstring has the Postgres `ON CONFLICT` upsert for P1-4), `injection.py` (11 regex rules + invisible-character stripping, sentence-level redaction with findings; `frame_untrusted_jd` escapes `& < >` so text can't break out of the tag; `UNTRUSTED_JD_SYSTEM_PROMPT`), `pii.py` (Presidio + `en_core_web_sm`, JD and resume presets, custom street-address recognizer, offline public-suffix list), `guard.py` (`guard_posting`). Presidio is an optional extra `pipelines[pii]`; spaCy family added to `no-build-package` (Intel-Mac wheels confirmed in the lock). 77 tests pass (20 adversarial + 10 benign false-positive checks); without the extra, PII tests skip.
- **Next:** Jie reviews the PR. P1-4 implements `DedupStore` on Postgres and calls `guard_posting` in `ats_ingestion_dag.py`.
- **Open decisions:** Small spaCy model tags tech names as PERSON/LOCATION in resumes: use the P2-2 skill taxonomy as `allow_list`, or switch to `en_core_web_lg` (~400 MB). Sheet sync not run from the cloud (no Google credentials).

### 2026-12-13 — Claude (claude.ai project thread)
- **Changed:** P1-4 on `feature/p1-4-airflow-dags-warehouse`. `pipelines/dags/ats_ingestion_dag.py` (6-hourly; one mapped task per board lands the raw API response in S3, then dedup against `ops.posting_fingerprints`, P1-3 guards, new postings landed as JSONL) triggers `warehouse_sync_dag.py` through the `staged_postings` asset (MERGE into `warehouse.dim_companies`, `dim_skills`, `fact_job_postings`, `bridge_job_skills`; copies `last_seen_at`/`frequency_index` from the dedup table; data-quality checks). Redshift-compatible DDL in `pipelines/src/pipelines/warehouse/schema.sql`. `pipelines.transform.enrich` derives `work_mode`, `seniority_level`, `industry_sector` and skills (104-skill seed taxonomy, tech and non-tech). Airflow container mounts the workspace `src/` folders on `PYTHONPATH`. 56 new tests (warehouse ones run against the stack's Postgres). Verified on the Docker stack: a scheduled and a manual `ats_ingestion` run (sample mode) each triggered a successful `warehouse_sync`; 4 postings with all slice columns, the second run only moved dedup counters.
- **Next:** Jie reviews the PR and runs `ats_ingestion` live (cloud sessions can't reach the ATS APIs). P1-5 (chunking + pgvector) reads full JD text from the `postings/` JSONL via `posting_s3_key`; P1-7 seeds `dim_companies` (the ingestion DAG already reads active boards from it).
- **Open decisions:** PII masking doesn't run inside Airflow, because the stock image lacks `pipelines[pii]` (Presidio + spaCy); a custom Airflow image would fix it. Sheet sync not run from the cloud (no Google credentials): Jie runs `scripts/sync_tasks_to_sheet.py` locally for P1-4.

### 2026-12-13 — Claude (claude.ai project thread)
- **Changed:** P1-5 on `feature/p1-5-chunking-pgvector`. New `pipelines.vectors`: `chunking.py` (JD requirement / responsibility / nice-to-have lines as atomic chunks, with fallbacks for postings without headers; resume bullets, plus a plain-text bullet parser as a stopgap until `mcp-resume-parser`), `embedding.py` (`GeminiEmbedder`: `gemini-embedding-2`, `output_dimensionality=1536`, task prefixes for documents vs queries, stdlib HTTP with retries; `HashingEmbedder`: deterministic offline stand-in), `store.py` (Pinecone-shaped `VectorStore`; `PgVectorStore` on `vectors.chunk_embeddings` with HNSW cosine + GIN metadata index; `InMemoryVectorStore`), `index.py` (re-embeds only changed text, deletes removed chunks). `warehouse_sync` gained an `index_vectors` task. 22 new tests (150 pass). `scripts/bench_pgvector.py`: 20k x 1536-dim vectors, top-10 p50 2.5 ms / p95 4.8 ms, filtered (10%) p95 15.5 ms, recall@10 1.00. Verified on the Docker stack: `ats_ingestion` (samples) triggered `warehouse_sync`, which indexed 18 chunks; a `reload_all` rerun embedded 0 and kept 18.
- **Next:** Jie reviews the PR; to use real embeddings, put `GEMINI_API_KEY` in `.env.local` (Airflow reads it) and leave `EMBEDDING_PROVIDER` empty or set it to `gemini`. P1-6 (BM25 + RRF + reranker) builds on `pipelines.vectors.search` and the same chunks.
- **Open decisions:** The committed Greenhouse list sample (`greenhouse_stripe_jobs_list.json`) has no `content`, so the two Stripe postings in sample runs have empty descriptions and no chunks (live runs request `content=true`); re-capture it with content if sample runs should cover Greenhouse. The Gemini embedder is tested against a mocked API only (no key in the cloud). Sheet sync not run from the cloud (no Google credentials).
- **Decided (Jie, 2026-12-13):** use Gemini instead of OpenAI everywhere (no OpenAI credits). The embedder is `gemini-embedding-2` at 1536 dims; blueprint, tasks, env and compose updated.

### 2026-12-14 — Claude (claude.ai project thread)
- **Changed:** P1-6 on `feature/p1-6-hybrid-search-rrf-reranker`. New `api.retrieval` (`apps/api/src/api/retrieval/`; first in `pipelines.search`, moved at Jie's call because retrieval runs at request time in the agents): `bm25.py` (Okapi BM25, tech-aware tokenizer + light stemmer, metadata filters, built from `VectorStore.scan`, new on both stores), `fusion.py` (RRF, k=60), `rerank.py` (`BgeReranker`: bge-reranker-large on ONNX Runtime, sigmoid scores; `download_bge` at a pinned HF commit; `TermOverlapReranker` offline stand-in), `hybrid.py` (`HybridSearcher`: top 50 per channel, RRF, top 25 to the reranker, drop < 0.70; `run()` returns every stage). Extra `api[rerank]`; `api` now depends on `pipelines` for the store/embedder, and the `pg_conn` fixture moved to the root `conftest.py`. Benchmark: 10 sample JDs (tech, healthcare, finance, retail; 40 clauses labeled lexical/semantic/mixed) vs 60 bullets from 6 sample candidates in `evals/retrieval_bench/sample_jds.json`; `scripts/bench_hybrid_search.py`. Offline (hashing embedder, no reranker): hybrid precision@3 0.875 (memory) / 0.887 (pgvector), BM25 0.887, dense 0.713 -> gate 0.80 passes. 22 new tests (178 pass with the stack up and `onnx` installed; the tiny-ONNX-graph test skips without `onnx`).
- **Next:** Jie runs the benchmark with real models on the Mac (`GEMINI_API_KEY` in `.env.local`, `uv sync --all-packages --all-extras`, `uv run python scripts/download_reranker.py`, then `scripts/bench_hybrid_search.py`) and reports the numbers; the 0.70 threshold may need tuning against them.
- **Open decisions:** The real bge model and Gemini embeddings were not run here (no key; huggingface.co is blocked from cloud sessions). BM25 is in memory per process; fine for resume bullets and thousands of JD chunks, revisit (Postgres-side BM25 or Pinecone sparse vectors) when JD volume grows. Sheet sync not run from the cloud (no Google credentials).

### 2026-12-15 — Claude (claude.ai project thread)
- **Changed:** P1-6 follow-up on PR #13 after Jie ran the real models. Gemini (`gemini-embedding-2`) benchmark: dense precision@3 0.988, hybrid 0.950, BM25 0.887 (gate 0.80 passes). `bge-reranker-large` checked correct (`scripts/check_reranker.py`: BAAI's panda example gives -5.6 / +5.8) but scores requirement-vs-bullet pairs low (right bullets median 0.13, wrong < 0.001); the blueprint's 0.70 cut-off left 33/40 clauses empty, question-style query templates made it worse, and pure reordering didn't beat RRF (0.938 vs 0.950) at ~3 s/query. So the reranker is now opt-in (`RERANKER_PROVIDER=bge`, `--rerank`) with no cut-off unless `RERANKER_THRESHOLD` is set. Also: scripts and Airflow load keys from `.env` and `.env.local` (`pipelines.envfile`), threshold sweep + score stats in the benchmark.
- **Next:** revisit reranking with the P2-6 golden dataset (options: `bge-reranker-v2-m3`, Gemini as judge, or a fine-tuned cross-encoder).
- **Decided (Jie, 2026-12-15):** hybrid (RRF) is the default; the reranker stays opt-in until P2-6.
- **Open decisions:** The blueprint (section 5) still says "drop < 0.70"; Gemini's doc, left unchanged.

