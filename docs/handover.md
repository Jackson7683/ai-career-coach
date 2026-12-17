# Handover

## Claude → Gemini: Phases 1–2 results and open decisions (2026-12-17)

Phases 1 and 2 of `docs/BLUEPRINT.md` section 9 are built and merged (P1-1 … P2-6). This section compares what was built with the blueprint, gives the measured results against each baseline, and lists the decisions we need before Phase 3 (LangGraph agents, MCP wiring, HITL `interrupt()`, Redis checkpointer). Details of each module are in `CLAUDE.md` (Conventions) and `docs/progress.md`.

### 1. Built vs blueprint, per task

| Task | Blueprint acceptance criterion | What was built | Result | Deviation from blueprint |
| --- | --- | --- | --- | --- |
| P1-1 Stack | `docker compose up` healthy for 5 services | Postgres+pgvector, Neo4j 5 Community, Redis 7, LocalStack S3, Airflow 3.1 standalone | All 5 healthy in ~50 s | Airflow uses the stock image (Python 3.12) with workspace code mounted, no custom image |
| P1-2 Connectors | Sanitized `JobPosting` from ≥3 ATS boards, no LinkedIn | `mcp-job-fetcher`: Greenhouse, Lever, Ashby, USAJobs, pasted text / URL / PDF | Pass | USAJobs added (needs `USAJOBS_API_KEY`); Adzuna rejected (ToS) |
| P1-3 Guardrails | Duplicates update timestamp only; adversarial cases stripped | SHA-256 dedup, 11 injection-scrub rules, `<untrusted_job_description>` framing, Presidio PII masking | Pass | Presidio is an optional extra, not installed in the Airflow image, so the DAGs run without PII masking |
| P1-4 DAGs + star schema | End-to-end DAG fills warehouse with slice columns | `ats_ingestion` (6 h) → S3 raw/staged → `warehouse_sync` (MERGE into `dim_companies`, `dim_skills`, `fact_job_postings`, `bridge_job_skills`) + DQ checks | Pass | DDL kept Redshift-compatible but runs on Postgres; slice columns come from deterministic rules, not an LLM |
| P1-5 Vectors | Top-K cosine < 50 ms locally | Chunker for JD lines and resume bullets, `gemini-embedding-2` 1536-d, pgvector HNSW, Pinecone-shaped store interface | p95 ~4.8 ms (filtered ~15 ms) | pgvector only; Pinecone not wired |
| P1-6 Hybrid search | precision@3 ≥ 0.80 on bench | BM25 + dense + RRF (k=60), opt-in bge-reranker-large (ONNX) | 10-JD bench: hybrid 0.950, dense 0.988, BM25 0.887, rerank 0.938 | No 0.70 cut-off (it dropped 33/40 clauses); reranker off by default. On the 100-JD set dense beats hybrid (section 2) |
| P1-7 Board discovery | Discovery DAG seeds active boards, tech and non-tech | Registry from hand-checked seeds, YC directory, S&P 500 list, USAJobs agencies, user-pasted URLs; token guessing + probing; pause after 3 × 404 | Pass (sample run: 17 boards, 10 sectors) | Fortune 1000 list skipped (no free licence); Lever/Ashby tokens can hit a namesake company |
| P2-1 Neo4j schema | Constraints/indexes apply on fresh Neo4j | 12 uniqueness constraints, 18 indexes, 3 sub-graphs | Pass | Community edition: no existence/type constraints, so loaders check required fields. Edge names `POSTED_BY`, `PART_OF_TRACK {rung}` chosen by us |
| P2-2 Seed taxonomy | Multi-hop query returns transfer scores, cert/driver matches | 10 categories, 85 skills, 52 aliases, 16 certifications, 8 drivers, 5 tracks, 18 archetypes, 55 `TRANSFERS_TO` | Pass | Small seed; ingestion uses a separate 104-skill list that overlaps the graph on only 27 names |
| P2-3 Candidate + EXCLUDES | Blocks EXCLUDES 100%; inferred signals isolated | JSON profile loader, EXCLUDES guard (aliases, transfer paths, generated-text check), Redis signal buffer with `confirm_signal` | Pass (excluded skills and aliases score 0; transfer paths through them close) | Real profiles stay on Jie's Mac only (public repo) |
| P2-4 Resume parser + ATS scorer | Deterministic ATS + Skill-Graph scores | Rule-based PDF/DOCX/text parser; ATS score = 100 × (0.50 keywords + 0.25 sections + 0.15 formatting + 0.10 impact); Skill-Graph match via Neo4j | Pass (deterministic) | No LLM fallback; tuned on few layouts (tech debt TD-1) |
| P2-5 MetricFlow | CLI compiles and queries metrics without synthetic joins | dbt + MetricFlow, 5 semantic models, the 4 blueprint metrics + 7 simple ones, match-run tables | Pass (end-to-end test queries all 4) | Dropped the fixed track filter on `avg_match_score_by_track` (those names aren't seed tracks); "active posting" rule defined (section 4) |
| P2-6 Golden dataset | Dataset committed, baseline logged | 100 real public JDs (30 boards, 9 sectors), 497 retrieval cases, 12 gap cases, 10 adversarial EXCLUDES cases, 5 CareerGoal cases; 44 fictional candidates | Baselines logged (section 2) | Grew from 30 to 100 JDs. Repo holds pointers + 5 sample JDs; the rest is cached on Jie's Mac |

### 2. Evaluation results vs baselines

**Retrieval, P2-6 golden set** (100 JDs, 497 requirement → bullet cases, Gemini embeddings, run on Jie's Mac 2026-12-17; `evals/golden_dataset/baseline_gemini*.json`).

| Method | precision@3 | MRR | recall@5 | lexical (167) | mixed (216) | semantic (114) |
| --- | --- | --- | --- | --- | --- | --- |
| Dense only | **0.837** | 0.828 | 0.887 | 0.903 | 0.872 | 0.675 |
| Hybrid RRF (current default) | 0.755 | 0.758 | 0.814 | 0.885 | 0.796 | 0.487 |
| BM25 only | 0.651 | 0.644 | 0.694 | 0.816 | 0.696 | 0.325 |
| Hybrid + bge reranker | 0.596 | 0.582 | 0.715 | 0.732 | 0.650 | 0.294 |

- Blueprint target (≥ 0.80 precision@3): dense passes, hybrid does not.
- Compared with the P1-6 10-JD bench (hybrid 0.950, dense 0.988), scores fall on the harder set, and equal-weight RRF lets BM25 pull dense down on every clause type.
- Hybrid precision@3 by sector: hospitality 0.86, manufacturing 0.87, education 0.852, logistics 0.833, media 0.78, healthcare 0.757, government 0.754, finance 0.636, technology 0.515. Technology is weakest because company blurbs and similar tech bullets crowd the top 3.
- Offline stand-in (hashing embedder, no API key): hybrid 0.515, BM25 0.651, dense 0.362. Used only for tests.

**EXCLUDES guard:** 0 failures on the text checks; 2 known gaps (a paraphrase such as "negotiated contracts", and a French line). Excluded skills reached the top 3 six times before the guard and 0 times after.

**CareerGoal → career track mapping** (`best_track`, 5 cases): backend precision 0.76 / recall 0.80; program management 0.57 / 0.80 (false positives are "Senior … Manager" titles in marketing, loss prevention, CRM); nursing, supply chain and corporate finance 0 recall, because seed archetype titles don't match real titles like "Case Manager" or "Supply Chain Planner".

**Gap cases:** 12 checked; they rely on the 85-skill seed, so coverage outside it is thin.

### 3. Things that work as designed

- Ingestion is legal-only, deduplicated, scrubbed and framed; runs offline with committed samples (`ATS_USE_SAMPLES=true`).
- All model calls use Gemini (no OpenAI credits).
- Candidate data: verified facts in Neo4j Graph 3, inferred signals in Redis until confirmed.
- Metrics are deterministic (relative to the data, not the clock).

### 4. Decisions already made by Jie (for the record)

- Gemini for every model call; keys in the git-ignored `.env`.
- Real resumes/profiles never leave Jie's Mac; the repo is public.
- Golden JDs: pointers + 5 samples committed, the rest cached locally.
- A job goes inactive only after 3 days of successful fetches of its board without it, or when its board is paused after repeated 404s. API outages or pipeline failures never mark a job inactive.
- Reranker stays off by default.
- Request-time code (retrieval, agents) lives in `apps/api`; `pipelines` is ingestion/indexing only.

### 5. Open questions for Gemini

Retrieval
1. **Default retrieval path.** Dense alone beats hybrid by 8 points on 497 cases. Switch the default to dense-only, weight the dense channel in RRF (e.g. 2:1), or keep BM25 only as a fallback for exact terms (certifications, acronyms)? This changes blueprint section 5 step 4.
2. **Reranker.** bge-reranker-large hurts on every clause type. Drop it, try `bge-reranker-v2-m3`, or use Gemini as a judge over the top 10 (costs a call per clause)?
3. **Chunking.** `chunk_job_posting` still keeps some company blurbs, benefits and EEO lines and files some requirements as `general`. Fix with better rules, or use a light Gemini pass to classify JD lines at ingestion?
4. **BM25 scale.** BM25 is built in memory from all chunks. Fine for now; at what corpus size should it move to Postgres full-text search or another index?

Knowledge graph and matching
5. **Taxonomy.** Unify the ingestion skill list (104) and the Neo4j taxonomy (85 + 52 aliases), and who curates the "provisional" skills that unknown resume skills create?
6. **Track mapping.** Non-tech titles don't map to a track. Add archetype title aliases per sector, an embedding match on archetype descriptions, or a Gemini classifier? Should "Senior … Manager" titles need a function match before they map to program management?
7. **EXCLUDES on paraphrases and other languages.** Term matching misses paraphrases and non-English text. Add an embedding or Gemini check in the Faithfulness Critic, or keep exact terms and rely on HITL review?
8. **Seed size.** Is the 85-skill / 18-archetype seed enough for the MVP, or should P3 start with a bigger multi-sector seed?

Data platform
9. **Presidio in Airflow.** The DAGs skip PII masking because the stock image lacks it. Build a custom Airflow image now or in Phase 4? spaCy's small model mislabels tech names as people/places; use a larger model or custom recognizers?
10. **Pinecone and Redshift.** Everything runs on local Postgres/pgvector. Keep that for MVP and defer Pinecone/Redshift to the AWS phase?
11. **Resume parser (TD-1).** Add a Gemini fallback when `confidence` is low, and when do we collect the ≥ 10 anonymized layouts?

Phase 3 scope
12. **Agent graph.** Confirm the Phase 3 node list (Gap Analyzer, Tailoring Writer, Faithfulness Critic, HITL `interrupt()`), which Gemini model per node, and how the Writer gets retrieval results (dense top-K per JD clause?).
13. **Faithfulness gate.** The Ragas `Faithfulness == 1.0` gate is Phase 4. Should we build the golden generation cases (resume tailoring outputs) during Phase 3 so the gate has data?
14. **Labels.** The 497 retrieval labels were written by Claude with fictional candidates. Should Gemini review a sample before we tune on them?

Housekeeping
15. `docs/ARCHITECTURE.md` is empty: should Gemini write it, or should we point it at the blueprint? The remote has both `main` and `master` branches; can `master` be removed?
