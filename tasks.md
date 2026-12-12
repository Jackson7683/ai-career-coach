# AI Job-Matching & Skill-Graph Career Coach — Tasks (Phase 1 & Phase 2)

> **Source of Truth**: Update checkboxes here as tasks progress, then sync to [AI Career Coach - Project Tracker (Jira)](https://docs.google.com/spreadsheets/d/19y75ZaNyHCE48NDKCba2HWHoxzi0oZ6tzD3vZIJ1djk/edit).
> **Status Legend**: `[ ]` = `To Do` | `[/]` = `In Progress` | `[~]` = `In Review` | `[x]` = `Done`

## Phase 1 (Weeks 1–2): Ingestion, Warehouse & Hybrid Search

- [x] **P1-1** | **Initialize Monorepo & Local Docker Stack** (`P0`, `3 pts`, Owner: `Claude Code + Jie`, Deps: `None`)
  - Set up Turborepo + UV workspace (`apps/api`, `apps/web`, `pipelines`, `ontology`, `mcp_servers`, `evals`, `infra`); configure `infra/docker-compose.yml` (Postgres+`pgvector`, Neo4j, Redis, LocalStack S3, Airflow), `.env.example`, and `CLAUDE.md`.
  - **AC**: `docker compose up` passes healthchecks for all 5 services.

- [~] **P1-2** | **Build Public ATS Connectors (`mcp-job-fetcher`)** (`P0`, `5 pts`, Owner: `Claude Code`, Deps: `P1-1`)
  - Implement MCP server & Python connectors for Greenhouse, Lever, Ashby JSON APIs + manual JD URL/PDF upload.
  - **AC**: Returns sanitized Pydantic `JobPosting` schema for `>= 3` ATS boards (zero LinkedIn scraping).

- [ ] **P1-3** | **Implement Deduplication, PII Masking & Injection Scrubber** (`P0`, `3 pts`, Owner: `Claude Code + Gemini`, Deps: `P1-2`)
  - Add SHA-256 fingerprinting (`[Company]+[Title]+[CleanedText]`), Presidio PII scrubber, and `<untrusted_job_description>` XML framing + regex sanitizer.
  - **AC**: Duplicate JDs update timestamp only; adversarial test cases stripped.

- [ ] **P1-4** | **Configure Airflow DAGs & S3/Postgres Star Schema** (`P0`, `5 pts`, Owner: `Claude Code`, Deps: `P1-2, P1-3`)
  - Build `ats_ingestion_dag.py` and `warehouse_sync_dag.py`; land raw JSON in S3/LocalStack and load `dim_skills`, `dim_companies`, `fact_job_postings` into Postgres (Redshift-compatible DDL).
  - **AC**: End-to-end DAG run populates warehouse tables.

- [ ] **P1-5** | **Implement Chunking & Dense Vector Indexing** (`P0`, `3 pts`, Owner: `Claude Code`, Deps: `P1-4`)
  - Chunk atomic `ResumeBullet`s and JD requirements; generate 1536-dim `text-embedding-3-large` vectors and upsert to `pgvector` (Pinecone-compatible interface).
  - **AC**: Top-K cosine similarity query returns `< 50ms` locally.

- [ ] **P1-6** | **Build BM25 + Dense Vector + RRF + Reranker** (`P0`, `5 pts`, Owner: `Claude Code + Gemini`, Deps: `P1-5`)
  - Implement sparse BM25 index + dense search fused via Reciprocal Rank Fusion ($k=60$), followed by `bge-reranker-large` cross-encoder filtering (`< 0.70` dropped).
  - **AC**: Precision benchmark passes on 10 sample JDs.

## Phase 2 (Weeks 3–4): Neo4j Skill-Graph Ontology & Semantic Layer

- [ ] **P2-1** | **Deploy Neo4j Schema & Unique Constraints** (`P0`, `3 pts`, Owner: `Gemini + Claude Code`, Deps: `P1-1`)
  - Write `ontology/cypher/schema.cypher` for `Candidate`, `Skill`, `JobPosting`, `ResumeBullet`, `ResumeVersion`, `Experience`, `CareerGoal`, `RoleArchetype`, `CareerTrack`.
  - **AC**: Constraints and indexes apply cleanly on fresh Neo4j instance.

- [ ] **P2-2** | **Seed Skill Taxonomy, Aliases & Transferability Weights** (`P0`, `5 pts`, Owner: `Gemini + Jie`, Deps: `P2-1`)
  - Author `ontology/cypher/seed_transferability.cql` with canonical `Skill` aliases (`ALIAS_OF`) and directed weighted `TRANSFERS_TO` edges (e.g., `Sybase -> PostgreSQL 0.85`, `Vert.x -> Async Concurrency 0.90`).
  - **AC**: Multi-hop Cypher query returns expected transfer scores.

- [ ] **P2-3** | **Model Candidate Profile, Goals & `EXCLUDES` Edges** (`P0`, `3 pts`, Owner: `Jie + Gemini`, Deps: `P2-1, P2-2`)
  - Load Jie's verified `Experience`/`ResumeBullet`s and encode hard `EXCLUDES` edges (e.g., `PostgreSQL`, `FIX protocol`, `Solidity`) + `CareerGoal` priority weights (comp, impact, leadership, WLB).
  - **AC**: Query blocks all `EXCLUDES` skills 100%.

- [ ] **P2-4** | **Build `mcp-resume-parser` & `mcp-ats-scorer`** (`P1`, `5 pts`, Owner: `Claude Code`, Deps: `P2-1, P2-3`)
  - Create MCP servers to parse PDF/DOCX resumes into structured `Experience`/`Bullet` JSON and score ATS keyword coverage + section alignment.
  - **AC**: Outputs deterministic ATS + Skill-Graph match scores.

- [ ] **P2-5** | **Define dbt MetricFlow Metrics (`metrics.yaml`)** (`P1`, `3 pts`, Owner: `Claude Code + Gemini`, Deps: `P1-4, P2-1`)
  - Create `ontology/semantic_layer/metrics.yaml` for `avg_match_score_by_track`, `top_missing_skills_30d`, and `remote_hybrid_ratio` against warehouse tables.
  - **AC**: MetricFlow CLI compiles and queries deterministic metrics without synthetic joins.

- [ ] **P2-6** | **Assemble 30-Case Golden Dataset & Baseline Eval** (`P1`, `3 pts`, Owner: `Jie + Gemini`, Deps: `P1-6, P2-3`)
  - Curate `evals/golden_dataset/prod_cases.json` with 30 real JDs, verified bullet mappings, and adversarial exclusion checks; run initial retrieval precision baseline.
  - **AC**: Dataset committed and baseline logged.

## Optional / To Discuss (not yet in the blueprint)

> Gaps found while building P1-2 (2026-12-12). Pending Jie + Gemini review before they get Jira IDs or blueprint changes.

- [ ] **OPT-1** | **JD Structured Extractor** (`Optional`, Owner: `TBD`, Deps: `P1-2, P1-3`)
  - LLM-based extraction from `JobPosting.description_text` into structured fields: seniority (Junior … Staff+), job family / `RoleArchetype` (e.g. "Senior Backend Developer" -> Software Engineer), required skills with `min_years` (feeds `REQUIRES` edges), visa sponsorship, and workplace type where the ATS has none (Greenhouse). Runs in the P1-4 ingestion DAG; precision checked in `evals`.
  - **Why**: ATS APIs only give title, department, location and free text; no board has a visa or years-of-experience field, and Greenhouse has no remote/hybrid/onsite field.
  - **AC**: TBD.

- [ ] **OPT-2** | **Industry & Seniority in the Skill Graph** (`Optional`, Owner: `TBD`, Deps: `P2-1`)
  - Add `Industry` (e.g. Finance, Technology) and `Seniority` to the P2-1 schema, as nodes or as properties on `Company` / `CareerTrack`; map companies to industries with a small curated lookup table rather than LLM guesses.
  - **Why**: enables Title -> Job Family -> Industry traversal and recommendations by background + years of experience.
  - **AC**: TBD.
