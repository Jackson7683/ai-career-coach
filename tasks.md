# AI Job-Matching & Skill-Graph Career Coach — Tasks (Phase 1 & Phase 2)

> **Source of Truth**: Update checkboxes here as tasks progress, then sync to [AI Career Coach - Project Tracker (Jira)](https://docs.google.com/spreadsheets/d/19y75ZaNyHCE48NDKCba2HWHoxzi0oZ6tzD3vZIJ1djk/edit).
> **Status Legend**: `[ ]` = `To Do` | `[/]` = `In Progress` | `[~]` = `In Review` | `[x]` = `Done`
> **Scope Note**: Planned project ends at **MVP2 (Phases 1–4)**. B2B Employer Portal features are excluded.

## Phase 1 (Weeks 1–2): Ingestion, Warehouse & Hybrid Search

- [x] **P1-1** | **Initialize Monorepo & Local Docker Stack** (`P0`, `3 pts`, Owner: `Claude Code + Jie`, Deps: `None`)
  - Set up Turborepo + UV workspace (`apps/api`, `apps/web`, `pipelines`, `ontology`, `mcp_servers`, `evals`, `infra`); configure `infra/docker-compose.yml` (Postgres+`pgvector`, Neo4j, Redis, LocalStack S3, Airflow), `.env.example`, and `CLAUDE.md`.
  - **AC**: `docker compose up` passes healthchecks for all 5 services.

- [x] **P1-2** | **Build Public ATS Connectors (`mcp-job-fetcher`)** (`P0`, `5 pts`, Owner: `Claude Code`, Deps: `P1-1`)
  - Implement MCP server & Python connectors for Greenhouse, Lever, Ashby JSON APIs + manual JD URL/PDF upload.
  - **AC**: Returns sanitized Pydantic `JobPosting` schema for `>= 3` ATS boards (zero LinkedIn scraping).

- [x] **P1-3** | **Implement Deduplication, PII Masking & Injection Scrubber** (`P0`, `3 pts`, Owner: `Claude Code + Gemini`, Deps: `P1-2`)
  - Add SHA-256 fingerprinting (`[Company]+[Title]+[CleanedText]`), Presidio PII scrubber, and `<untrusted_job_description>` XML framing + regex sanitizer.
  - **AC**: Duplicate JDs update timestamp only; adversarial test cases stripped.

- [x] **P1-4** | **Configure Airflow DAGs & S3/Postgres Star Schema** (`P0`, `5 pts`, Owner: `Claude Code`, Deps: `P1-2, P1-3`)
  - Build `ats_ingestion_dag.py` and `warehouse_sync_dag.py`; land raw JSON in S3/LocalStack and load `dim_skills`, `dim_companies`, `fact_job_postings`, and `bridge_job_skills` into Postgres (Redshift-compatible DDL). Ensure `pipelines/transform/` populates `industry_sector`, `work_mode` (`remote`/`hybrid`/`onsite`), and `seniority_level` on `fact_job_postings` for Phase 2 MetricFlow slices.
  - **AC**: End-to-end DAG run populates warehouse tables with all MetricFlow slice columns.

- [x] **P1-5** | **Implement Chunking & Dense Vector Indexing** (`P0`, `3 pts`, Owner: `Claude Code`, Deps: `P1-4`)
  - Chunk atomic `ResumeBullet`s and JD requirements; generate 1536-dim `gemini-embedding-2` vectors and upsert to `pgvector` (Pinecone-compatible interface).
  - **AC**: Top-K cosine similarity query returns `< 50ms` locally.

- [x] **P1-6** | **Build BM25 + Dense Vector + RRF + Opt-In Reranker** (`P0`, `5 pts`, Owner: `Claude Code + Gemini`, Deps: `P1-5`)
  - Implement sparse BM25 index + dense search fused via Reciprocal Rank Fusion (`k=60`) as default; keep `BgeReranker` opt-in (`RERANKER_PROVIDER=bge`) with no hardcoded `0.70` cut-off (calibrate any future threshold via `P2-6`).
  - **AC**: Precision benchmark passes `>= 0.80` mean precision@3 (`0.950` achieved on 10 sample JDs).

- [x] **P1-7** | **Build ATS Board Discovery & `dim_companies` Registry** (`P0`, `3 pts`, Owner: `Claude Code + Gemini`, Deps: `P1-2, P1-4`)
  - Implement weekly `company_discovery_dag.py` to populate `dim_companies` (`company_name`, `industry_sector`, `ats_provider`, `board_token`, `is_active`, `consecutive_failures`) from public directories (`yc-oss/api`, open ATS lists), public employer registries (S&P 500 / Fortune 1000 / SEC EDGAR), USAJobs API, and user-pasted URLs (excluding Adzuna free-tier aggregation per ToS); auto-pause boards on consecutive 404s.
  - **AC**: Discovery DAG seeds active ATS boards across tech and non-tech sectors.

## Phase 2 (Weeks 3–4): Neo4j Skill-Graph Ontology & Semantic Layer

- [x] **P2-1** | **Deploy Neo4j Schema & Unique Constraints** (`P0`, `3 pts`, Owner: `Gemini + Claude Code`, Deps: `P1-1`)
  - Write `ontology/cypher/schema.cypher` for 3 decoupled sub-graphs (**Skill & Capability**, **Market & Career Path**, **User Identity**), including `:Candidate`, `:Skill`, `:Certification`, `:CareerDriver`, `:JobPosting`, `:Company`, `:ResumeBullet` (`embedding_id` only—no vectors in Neo4j), `:ResumeVersion`, `:Experience`, `:CareerGoal` (nullable `target_title`, `raw_intent`, `goal_mode`, `[:SEEKS_DRIVER]`, `[:MAPS_TO]`), `:RoleArchetype`, and `:CareerTrack`.
  - **AC**: Constraints and indexes apply cleanly on fresh Neo4j instance.

- [x] **P2-2** | **Seed Skill Taxonomy, Aliases & Transferability Weights** (`P0`, `5 pts`, Owner: `Gemini + Jie`, Deps: `P2-1`)
  - Author `ontology/cypher/seed_transferability.cql` with multi-sector `:Skill` nodes (`category`, `industry_sector`), `:Certification` gates (`RN`, `CPA`, `PMP`, `Series 7`), `:CareerDriver` nodes (`Public Visibility`, `IC Longevity`, `Low Burnout`, `People Management`, `High Equity Upside`), canonical `[:ALIAS_OF]` edges, `:RoleArchetype` ladders on `:CareerTrack` via `[:PART_OF_TRACK {rung}]`, and directed weighted `[:TRANSFERS_TO]` edges (e.g., `Sybase -> PostgreSQL 0.85`, `Vert.x -> Async Concurrency 0.90`).
  - **AC**: Multi-hop Cypher query returns expected transfer scores and certification/driver matches.

- [x] **P2-3** | **Model Candidate Profile, Goals & `EXCLUDES` Edges** (`P0`, `3 pts`, Owner: `Jie + Gemini`, Deps: `P2-1, P2-2`)
  - Load Jie's verified `Experience`/`ResumeBullet`s and encode hard `EXCLUDES` edges (e.g., `PostgreSQL`, `FIX protocol`, `Solidity`) + abstract `:CareerGoal` (`goal_mode`, `[:SEEKS_DRIVER]`, universal weights). Keep the inferred behavioral preference buffer separate from verified `Graph 3` facts.
  - **AC**: Query blocks all `EXCLUDES` skills 100% and isolates inferred signals from verified bullets.

- [x] **P2-4** | **Build `mcp-resume-parser` & `mcp-ats-scorer`** (`P1`, `5 pts`, Owner: `Claude Code`, Deps: `P2-1, P2-3`)
  - Create MCP servers to parse PDF/DOCX resumes into structured `Experience`/`Bullet` JSON and score ATS keyword coverage + section alignment.
  - **AC**: Outputs deterministic ATS + Skill-Graph match scores.

- [x] **P2-5** | **Define dbt MetricFlow Metrics (`metrics.yaml`)** (`P1`, `3 pts`, Owner: `Claude Code + Gemini`, Deps: `P1-4, P2-1`)
  - Create `ontology/semantic_layer/semantic_models.yml` (`job_postings_sm`, `job_skill_demand_sm`, `match_runs_sm`) and `metrics.yaml` (`avg_match_score_by_track`, `top_missing_skills_30d`, `remote_hybrid_ratio`, `skill_market_unlock_rate`) sliced by `industry_sector` and `work_mode`.
  - **AC**: MetricFlow CLI compiles and queries deterministic metrics without synthetic joins.

- [x] **P2-6** | **Assemble 30-Case Golden Dataset & Baseline Eval** (`P1`, `3 pts`, Owner: `Jie + Gemini`, Deps: `P1-6, P2-3`)
  - Curate `evals/golden_dataset/prod_cases.json` with 30 real JDs (including general-public non-tech roles), abstract `CareerGoal` test cases, verified bullet mappings, and adversarial `EXCLUDES` checks; run initial retrieval precision baseline.
  - **AC**: Dataset committed and baseline logged.
  - Done 2026-12-17 (PRs #28, #29, #30): grown to 100 JDs at Jie's request; 497 retrieval cases; Gemini baseline dense 0.837 / hybrid 0.755 / hybrid+rerank 0.596 precision@3.

## Tech Debt

- [ ] **TD-1** | **Resume parser needs revisits** (`P2`, `2 pts`, Owner: `Claude Code + Jie`, Deps: `P2-4`)
  - `mcp-resume-parser` is rule-based and has only been tuned against a handful of layouts (two fixtures plus one real resume, tested 2026-12-17). Expect to re-tune it as more real resumes come in. Issues found and fixed in P2-4: "Till date" end dates not read as current; a wrapped bullet's last line taken as the next job's company; date-first job headers with a right-aligned location; "Client:" sub-headers under staffing/consulting employers split into fake jobs; labelled skill lists inside the summary ("Technologies: ...") and certifications under an "ADDITIONAL" heading missed; education entries without "University" in the name merged; parsed skill names not matching the graph taxonomy (now aliased).
  - Still open: a division or team glued to the location on right-aligned header lines stays in `location` (e.g. "Markets New York, NY"); year-only ranges guess January / December; `confidence` stayed high while the layout was misread, so it needs checks that catch these cases; the resume skill vocabulary (`skills_seed.json`) and the Neo4j taxonomy are still two lists; no LLM fallback for unreadable layouts yet.
  - **AC**: A set of at least 10 varied, anonymized resume layouts (tech and non-tech, PDF and DOCX) parses with correct roles, companies and dates, and `confidence` drops when it doesn't.
