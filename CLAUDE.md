# AI Career Coach

An AI-based application to help people boost their career growth: an AI Job-Matching & Skill-Graph Career Coach.

> **Status:** Early scaffold. The architecture and build plan are in [`docs/BLUEPRINT.md`](docs/BLUEPRINT.md). [`docs/handover.md`](docs/handover.md) is still a placeholder for Gemini's handover.

## Who works here

Jie (owner) collaborates with three AI agents that don't share context directly:

- **Claude project** (claude.ai threads, cloud)
- **Claude Code** (Jie's local VS Code)
- **Gemini** (planning: business background, architecture, dev phases)

**The repo is the shared memory.** If it isn't written down here, other agents won't know it.

## Collaboration rules

1. **At session start:** read [`docs/handover.md`](docs/handover.md) and [`docs/progress.md`](docs/progress.md).
2. **When finishing work:** append an entry to `docs/progress.md` (format is in that file).
3. **Commit and push often.** Don't leave work only on your machine or session.
4. **Small PRs**, one concern each. Don't commit straight to `main` once it exists.
5. Record decisions (stack, conventions, ownership) in this file, not only in chat.

## Source of Truth
- Read `docs/BLUEPRINT.md` and `docs/ARCHITECTURE.md` before designing modules or schemas.
- Track progress in `tasks.md` (mirroring Jira IDs `P1-1` through `P2-6`).

## Stack

### Monorepo Layout
- `apps/api`: FastAPI + LangGraph agents, guardrails, Redis cache
- `apps/web`: React 18 + TypeScript + Visx UI
- `pipelines`: Apache Airflow DAGs & Pydantic transforms
- `ontology`: Neo4j Cypher (`schema.cypher`, `seed_transferability.cql`) & dbt MetricFlow (`metrics.yaml`)
- `mcp_servers`: `job_fetcher`, `resume_parser`, `ats_scorer`
- `evals`: Golden dataset & Ragas regression gate (`Faithfulness == 1.0`)
- `infra`: `docker-compose.yml` (local dev) & Terraform (AWS)

### Hard Engineering Rules
1. Local-first dev: run Postgres/pgvector, Neo4j, Redis, LocalStack S3, and Airflow via `infra/docker-compose.yml` ($0 cloud cost).
2. Legal ingestion only: use public ATS APIs (Greenhouse, Lever, Ashby), the official USAJobs API, or user-uploaded JDs—never scrape LinkedIn.
3. Zero-hallucination guardrails: enforce Neo4j `EXCLUDES` edges and wrap all external JD text in `<untrusted_job_description>` tags.
4. Never commit `.env`, `.env.local` or secret keys.

## Local setup

```bash
uv sync --all-packages          # Python workspace (root + apps/api, pipelines, mcp_servers/*, evals)
uv sync --all-packages --all-extras  # same, plus optional extras (pipelines[pii]: Presidio + spaCy; api[rerank]: ONNX reranker)
npm install                     # JS workspace (apps/web) + Turborepo
cp .env.example .env            # local-only defaults for the Docker stack
npm run stack:up                # docker compose up -d --wait: returns when all 5 services are healthy
npm run stack:down              # stop (add `-v` to the compose command to wipe volumes)
```

| Service | Image | Host port | Healthcheck |
| --- | --- | --- | --- |
| Postgres + pgvector | `pgvector/pgvector:pg17` | 5432 | `pg_isready`; init creates `vector` extension and `airflow` DB |
| Neo4j | `neo4j:5-community` | 7474 / 7687 | HTTP 7474 |
| Redis | `redis:7-alpine` | 6379 | `redis-cli ping` |
| LocalStack (S3) | `localstack/localstack:4.9` | 4566 | init hook done; creates `career-coach-raw` bucket |
| Airflow | `apache/airflow:3.1.8` (standalone, LocalExecutor) | 8080 | `/api/v2/monitor/health` (DB + scheduler) |

Airflow UI login: `admin` / `AIRFLOW_ADMIN_PASSWORD` from `.env`. DAGs are mounted from `pipelines/dags`; `pipelines/src` and `mcp_servers/job_fetcher/src` are mounted and put on `PYTHONPATH` (stock image, Python 3.12, no pip install). Connection ids `warehouse_postgres` and `aws_localstack` are preset via env. Unpause `company_discovery`, `ats_ingestion` and `warehouse_sync`, then trigger `company_discovery` (fills the board registry) and `ats_ingestion`; with `ATS_USE_SAMPLES=true` in `.env` (or the run param `use_samples`) it reads the committed sample responses instead of the live ATS APIs. Extra boards: Airflow Variable `ats_boards` = `[{"provider": "lever", "board": "spotify"}, ...]`. PII masking runs only where `pipelines[pii]` is installed, which the stock Airflow image is not.

**uv workspace note:** workspace members are normal installable packages (hatchling, `src/` layout), so `import api`, `import job_fetcher` etc. work after `uv sync --all-packages`. To protect the Intel Mac, `[tool.uv] no-build-package` in the root `pyproject.toml` holds heavy native libraries (numpy, torch, pydantic-core, psycopg, grpcio, …) to prebuilt wheels: uv never compiles them, so it picks a version with a darwin-x86_64 wheel or fails at lock time. When you add a dependency with native code, add it to that list.

**Blueprint folders vs. Python packages:** all folders from the `docs/BLUEPRINT.md` repo tree exist (empty ones hold a `.gitkeep`). Python code lives inside each member's package, so the blueprint's `apps/api/src/agents/` is `apps/api/src/api/agents/` (same for `cache`, `core`, `guardrails`, `routes`) and `pipelines/transform/` is `pipelines/src/pipelines/transform/`. Import them as `api.agents`, `pipelines.transform`.

## Conventions

- **Branches:** `type/task-id-short-description`, e.g. `feature/p1-1-monorepo-docker-stack`, `fix/p1-3-dedup-hash`. Branch from an up-to-date `main`.
- **Task tracking:** when starting a task, mark it `[/]` in `tasks.md` and run `uv run python scripts/sync_tasks_to_sheet.py` (reads `GOOGLE_APPLICATION_CREDENTIALS` or `GOOGLE_SERVICE_ACCOUNT_JSON` from `.env`). Mark `[~]` when its PR is open, `[x]` when merged, and sync again.
- **Shared schemas:** Pydantic schemas and text sanitizers live in `pipelines/src/pipelines/transform/` (e.g. `JobPosting`), imported as `pipelines.transform` by MCP servers and DAGs (Jie, 2026-12-12). Keep `pipelines` runtime deps light; Airflow-only deps go in an optional extra.
- **Ingestion guardrails (P1-3):** `pipelines.transform` has `fingerprint_posting` / `InMemoryDedupStore` (SHA-256 dedup; duplicates only bump `last_seen_at` and `frequency_index`), `scrub_injection`, `frame_untrusted_jd` + `UNTRUSTED_JD_SYSTEM_PROMPT`, and `guard_posting` (fingerprint, scrub, mask in that order). Any prompt that includes JD text must use `frame_untrusted_jd` and the system prompt. PII masking is `pipelines.transform.pii` (needs the `pii` extra; imported lazily so the base install stays light).
- **Warehouse & DAGs (P1-4):** `pipelines/dags/ats_ingestion_dag.py` (every 6h: fetch boards, land raw API JSON at `raw/{provider}/{board}/dt=.../`, dedup in `ops.posting_fingerprints`, guard, land new postings at `postings/dt=.../*.jsonl`) emits the `staged_postings` asset, which triggers `warehouse_sync_dag.py` (enrich + MERGE into `warehouse.dim_companies`, `dim_skills`, `fact_job_postings`, `bridge_job_skills`, then data-quality checks). Logic lives in `pipelines.ingest`, `pipelines.lake`, `pipelines.warehouse` (DDL in `warehouse/schema.sql`); DAG files stay thin. DDL must stay Redshift-compatible: no SERIAL/IDENTITY, JSONB, arrays, TEXT, CHECK or ON CONFLICT; keys are SHA-256 hex from Python; loads go staging table + MERGE. Slice columns (`work_mode`, `seniority_level`, `industry_sector`) and skills come from deterministic rules in `pipelines.transform.enrich`; skills use the seed taxonomy `transform/data/skills_seed.json` until P2-2. A `dim_companies` row with `industry_sector_source = 'registry'` (P1-7) keeps its sector, board and health columns.
- **Board registry (P1-7):** `pipelines.registry` + weekly `pipelines/dags/company_discovery_dag.py` decide which boards `ats_ingestion` polls. Boards live in `ops.company_boards` (one row per board; `ops.discovery_candidates` remembers probe outcomes, misses retried after 28 days; `ops.board_submissions` holds user-pasted URLs). Sources: hand-checked `registry/data/seed_boards.json` (tech and non-tech), yc-oss/api (active + hiring YC companies), the S&P 500 data package (Wikipedia-derived, CC BY-SA 4.0: fetched at run time, not committed), federal agencies from the USAJobs code list (each agency subelement code is a "board", provider `usajobs`, sector `government`; postings via `job_fetcher.connectors.usajobs`, which needs `USAJOBS_API_KEY` + `USAJOBS_EMAIL` in `.env`: Jie chose to include it, 2026-12-15; without them the source is skipped and fetches fail without pausing; live check `scripts/check_usajobs.py`), and pasted URLs (`submit_board_url` / `scripts/submit_board_url.py`). Directories have no ATS info, so tokens are guessed (directory slug, domain, name) and probed against the public Greenhouse / Lever / Ashby APIs (`HttpProber`, max 4 req/s per host); a board counts only with >= 1 open job, and a Greenhouse board whose company name differs is rejected. Adzuna is not a source (ToS: no free-tier aggregation, Jie 2026-12-15). `ats_ingestion` records every fetch: success resets `consecutive_failures`, a 404 adds one, 3 in a row pause the board (timeouts / 5xx don't count); the weekly run re-probes paused boards and re-activates them. `dim_companies` mirrors each company's primary board (active, most jobs) with `industry_sector_source = 'registry'`; the posting loader files postings from a registered board under the registry company (Lever/Ashby postings only carry the token). Connector errors carry `ConnectorError.status_code`. Sample runs (`use_samples`) use fictional directories and canned answers (`SampleProber`); their fictional boards get paused by the first live runs. Cloud sessions can't reach the ATS APIs: live discovery runs on Jie's Mac.
- **Vectors (P1-5):** `pipelines.vectors` chunks JD requirement/responsibility lines (`chunk_job_posting`; company blurbs, benefits and EEO text skipped) and resume bullets (`chunk_resume_bullets`), embeds them (`embedder_from_env`: `EMBEDDING_PROVIDER=gemini` is `gemini-embedding-2` at 1536 dims and needs `GEMINI_API_KEY` or `GOOGLE_API_KEY`; documents and queries get Google's task prefixes, so search with `embed(..., query=True)`; `hashing` is an offline lexical stand-in for tests) and upserts into `vectors.chunk_embeddings` on pgvector (HNSW cosine). Stores follow a Pinecone-shaped `VectorStore` protocol (`upsert`/`query`/`fetch`/`delete`/`list` by id prefix, per namespace `jd_requirements` / `resume_bullets`, Pinecone filter syntax) and are bound to one embedding model, so vectors from different models are never compared. Chunk ids are `<doc_id>#<hash>` (doc_id = `posting_key` or resume version id); re-indexing skips unchanged text and deletes removed chunks. `warehouse_sync` runs `index_vectors` after the load. The vector table is operational Postgres, not part of the Redshift-compatible warehouse DDL. Benchmark: `uv run python scripts/bench_pgvector.py`.
- **Hybrid search (P1-6):** request-time retrieval lives in the API, not the ingestion pipelines (Jie, 2026-12-14): `api.retrieval.HybridSearcher` (`apps/api/src/api/retrieval/`) runs BM25 (`BM25Index`, in memory, built from the vector store's chunk metadata via `VectorStore.scan`; tokenizer keeps `c++`/`c#`/`.net`/`node.js`/`ci/cd`) and the dense channel over the same chunks and fuses them with RRF (`k=60`). Call `refresh()` after indexing new chunks. The `bge-reranker-large` step is opt-in (`RERANKER_PROVIDER=bge`; optional `RERANKER_THRESHOLD`, no cut-off by default): measured on Jie's Mac (2026-12-15) it is set up correctly but scores requirement-vs-bullet pairs low (right bullets median 0.13), so the blueprint's 0.70 cut-off dropped 33/40 clauses, and reordering didn't beat RRF (precision@3 0.938 vs 0.950) at ~3 s/query. It runs on ONNX Runtime (extra `api[rerank]`: onnxruntime, tokenizers, numpy; no PyTorch, which has no Intel-Mac wheels for Python 3.13; onnxruntime locked at 1.23.2 for Intel Mac); model files (~2.3 GB, pinned commit) via `uv run python scripts/download_reranker.py`, sanity check `scripts/check_reranker.py`. Precision benchmark: 10 sample JDs in `evals/retrieval_bench/sample_jds.json`, `uv run python scripts/bench_hybrid_search.py [--rerank]` (gate: mean precision@3 >= 0.80; with Gemini: hybrid 0.950, dense 0.988, BM25 0.887); an offline version runs in `evals/tests`.
- **Neo4j schema (P2-1):** `ontology/cypher/schema.cypher` holds the constraints and indexes for the 3 sub-graphs (12 uniqueness constraints as in BLUEPRINT section 4, 18 range/text/fulltext indexes); apply with `npm run graph:schema` (`scripts/apply_neo4j_schema.py`: idempotent, then verifies by name against `SHOW CONSTRAINTS` / `SHOW INDEXES`; `--verify-only`). Code: `api.graph.schema`. Every statement is named and `IF NOT EXISTS`, so changing a definition needs a `DROP` first; retired objects stay in the file as `DROP ... IF EXISTS` (verify fails while they exist). Neo4j 5 Community has no existence / type / key constraints, so loaders check required properties. Keys: `Skill`, `SkillCategory`, `Certification`, `CareerDriver` by `name`; everything else by `id`, except `:Experience`, which has no unique constraint (Jie's blueprint update, 2026-12-15: one per resume version; plain index on `id`); `Company.id` / `JobPosting.id` reuse the warehouse `company_key` / `posting_key`. Private (Graph 3) nodes other than `:Candidate` carry an indexed `candidate_id` for tenant scoping. No vectors in Neo4j: `ResumeBullet.embedding_id` is the pgvector chunk id. Edges the blueprint leaves unnamed (Jie, 2026-12-15: name them semantically): `(:JobPosting)-[:POSTED_BY]->(:Company)`, `(:RoleArchetype)-[:PART_OF_TRACK {rung}]->(:CareerTrack)`.
- **Seed & candidate graph (P2-2, P2-3):** `npm run graph:seed` loads `ontology/cypher/seed_transferability.cql` (`api.graph.seed`, one transaction, idempotent; apply the schema first). Verified candidate facts come from one JSON profile per candidate and resume version (`api.graph.profile.CandidateProfile`; template `ontology/candidates/example_candidate.json`, fictional). Real profiles live in git-ignored `ontology/candidates/private/` on Jie's Mac only (Jie, 2026-12-16: the repo is public, never commit or upload a real resume). `npm run graph:candidate -- <file> [--check] [--require "A,B"]` validates and loads it (`api.graph.candidate.load_candidate`): skill names resolve case-insensitively through `[:ALIAS_OF]`, unknown skills become `provisional: true` `:Skill`s, unknown certifications / drivers / archetypes are refused, a skill both demonstrated and excluded is refused, bullet node ids are `<resume_version_id>:<bullet id>` and `embedding_id` is the P1-5 chunk id. The file is authoritative on reload for its resume version, credentials and `source: "profile"` edges; `source: "confirmed_signal"` edges survive. `api.graph.excludes` is the guard: `skill_coverage` scores an excluded skill (or any alias) 0 and never routes a `TRANSFERS_TO` path through one, `verified_skills` never lists one, `find_excluded_mentions` checks generated text (short all-caps aliases like `FIX` match case-sensitively). Inferred preferences stay out of Neo4j in `api.graph.signals` (`RedisSignalBuffer`, 30-day TTL; `InMemorySignalBuffer` in tests) until the candidate confirms one with `confirm_signal`, which writes the `EXCLUDES` / `SEEKS_DRIVER` edge.
- **Resume parser & ATS scorer (P2-4):** `mcp_servers/resume_parser` (`uv run mcp-resume-parser`; tools `parse_resume`, `parse_resume_text`, `resume_to_profile`) reads PDF (pypdf), DOCX (stdlib zip + XML, no lxml; DTD/entity declarations refused) or text and returns `ParsedResume`: sections, experiences (role, company, location, dates, bullets), education, listed skills, certifications, `warnings` and `confidence` (low = hand to a human or a light LLM pass). Rules only, no model calls; contact details are never returned (presence flags only); current jobs get a tenure only when `as_of` is passed, so output doesn't change with the clock. Bullets are tagged with `pipelines.transform.enrich.match_skills` (the JD vocabulary). `to_profile` makes a draft P2-3 profile (unverified; extras under `_` keys). `mcp_servers/ats_scorer` (`uv run mcp-ats-scorer`; tools `score_resume`, `score_skill_graph`): `score_resume` = 100 x (0.50 keyword coverage + 0.25 section alignment + 0.15 formatting + 0.10 impact density), required JD skills weigh 1 and "nice to have" 0.5; `ats_scorer.graph.skill_graph_match` finds JD skills with the Neo4j vocabulary (aliases and provisional skills, longest match wins) and scores them with `api.graph.skill_coverage` (EXCLUDES score 0; resumes naming an excluded skill are flagged). Test fixtures are built in memory; `sample_resume.txt` is fictional.
- **LLM provider:** Google Gemini for every model call (embeddings now; generation later). No OpenAI usage: Jie has no OpenAI credits (Jie, 2026-12-13). Key: `GEMINI_API_KEY` (or `GOOGLE_API_KEY`) in the gitignored `.env` or optional `.env.local` (Jie, 2026-12-15: keys may live in `.env`). Scripts call `pipelines.envfile.load_env_files()` (`.env`, then `.env.local`; shell variables win), and the Airflow container reads both files, so nobody needs to `source` anything.
- **Testing:** `uv run pytest`. Warehouse tests need the stack's Postgres (`npm run stack:up`) and skip without it; each makes a throwaway database. Override with `WAREHOUSE_TEST_DSN`.
- _TBD: code style, commit messages._

## Ownership

_TBD (which agent/person owns which area)._
