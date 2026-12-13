# FastAPI Application Layer: Endpoint Surface & REST vs. LLM Split

**Scope:** MVP1 & MVP2 (B2C AI Job-Matching & Skill-Graph Career Coach)  
**Target Service:** `apps/api/src/routes/` (FastAPI + LangGraph + SSE Streaming)  

## Architecture Summary

| Classification | Count | Latency Target | LLM Cost | Purpose |
| :--- | :---: | :--- | :--- | :--- |
| **Traditional Deterministic REST** | 15 | `< 150ms` (p95) | `$0` | CRUD, Neo4j traversals, dbt MetricFlow SQL, ATS scoring, offer math, HITL commits |
| **LLM-Backed (SSE / Cached)** | 7 | Streaming / Cached | Tiered (`Light` vs. `Frontier`) | Reflexion resume tailoring, Global Copilot, STAR/drill generation, URL JD extraction |
| **Total Application Endpoints** | **22** | — | — | **~68% Deterministic REST / ~32% LLM-Backed** |

---

## Endpoint Inventory by Module

### 1. Resume Center

| Method & Path | Type | Backing Engine / Store | Responsibility |
| :--- | :--- | :--- | :--- |
| `POST /api/v1/resumes/upload` | **REST** *(Deterministic, light LLM fallback)* | `mcp-resume-parser`, Postgres, Neo4j (`Graph 3`), Pinecone | Parse uploaded PDF/DOCX into structured `Experience` and `ResumeBullet` nodes; invoke lightweight LLM only for malformed layouts |
| `GET /api/v1/resumes` | **REST** | Postgres, Neo4j (`Graph 3`) | List all `ResumeVersion` records and summary scores for the authenticated candidate |
| `GET /api/v1/resumes/{resume_id}` | **REST** | Postgres, Neo4j (`Graph 3`) | Fetch full structured resume version, bullets, and deterministic score breakdown |
| `POST /api/v1/resumes/{resume_id}/score` | **REST** | `mcp-ats-scorer`, Neo4j (`Graphs 1–3`) | Compute deterministic ATS keyword coverage, impact density, and Skill-Graph match score |
| `POST /api/v1/resumes/{resume_id}/tailor` | **LLM (SSE)** | LangGraph Reflexion (`Gap Analyzer` → `Writer` → `Critic`) | Stream live bullet diffs, `TRANSFERS_TO` justifications, and `Faithfulness == 1.0` + `EXCLUDES` verification; pauses at HITL `interrupt()` |

### 2. Career Center

| Method & Path | Type | Backing Engine / Store | Responsibility |
| :--- | :--- | :--- | :--- |
| `GET /api/v1/career/goals` | **REST** | Neo4j (`Graph 3`) | Retrieve `CareerGoal` (`raw_intent`, `goal_mode`, numeric weights), `[:SEEKS_DRIVER]` links, and `[:MAPS_TO]` archetypes |
| `PUT /api/v1/career/goals` | **REST** | Neo4j (`Graph 3`) | Update explicit goal weights, `:CareerDriver` priorities, or `EXCLUDES` boundaries |
| `GET /api/v1/career/skill-radar` | **REST** | Neo4j (`Graphs 1–3`) | Compute exact matches, weighted `[:TRANSFERS_TO]` skills, and missing gaps for `<SkillGapRadar />` |
| `GET /api/v1/career/trajectories` | **REST** | Neo4j (`Graph 2`) | Traverse `[:PROGRESSES_TO]` ladders across `:RoleArchetype` and `:CareerTrack` nodes |
| `POST /api/v1/career/skill-roi` | **REST** | Redshift (MetricFlow), Neo4j (`Graphs 1–3`) | Run counterfactual query calculating incremental active `JobPosting` matches unlocked per missing skill |

### 3. Job Markets

| Method & Path | Type | Backing Engine / Store | Responsibility |
| :--- | :--- | :--- | :--- |
| `GET /api/v1/jobs/recommendations` | **REST** | BM25, Pinecone/`pgvector`, Neo4j (`Graphs 1–3`) | Execute Hybrid RRF search filtered by `EXCLUDES`, `:Certification` gates, and `CareerGoal` preference weights |
| `POST /api/v1/jobs/ingest-url` | **LLM (Light + Cached)** | `mcp-job-fetcher`, Redis Semantic Cache, Pydantic LLM | Fetch raw JD URL, strip prompt-injection payloads, and extract structured requirements inside `<untrusted_job_description>` tags |
| `POST /api/v1/jobs/{job_id}/interact` | **REST** | Neo4j (`Graph 3`), Postgres | Record `JOB_INTERACTION` (`SAVED`, `LIKED`, `SKIPPED`, `APPLIED`) and update the inferred behavioral preference buffer |
| `GET /api/v1/jobs/market-analytics` | **REST** | Redshift + dbt MetricFlow | Serve deterministic market metrics (`avg_match_score_by_track`, `top_missing_skills_30d`, `remote_hybrid_ratio`) |
| `GET /api/v1/jobs/{job_id}/fit-explanation` | **LLM (Cached)** | Redis Semantic Cache, Lightweight LLM, Neo4j | Generate concise natural-language explanation of why a posting aligns or conflicts with the user's `CareerGoal` |

### 4. Interview Prep & Story Bank

| Method & Path | Type | Backing Engine / Store | Responsibility |
| :--- | :--- | :--- | :--- |
| `POST /api/v1/prep/{job_id}/generate` | **LLM (SSE)** | LangGraph, Frontier LLM, Neo4j (`Graphs 1–3`) | Synthesize role-specific STAR behavioral stories from verified `ResumeBullet` nodes, gap-defense talking points, and system design drills |
| `GET /api/v1/prep/{job_id}/playbook` | **REST** | Postgres | Retrieve saved interview playbook, STAR stories, and drill history for a tracked job |

### 5. Application Funnel & Offer Comparator

| Method & Path | Type | Backing Engine / Store | Responsibility |
| :--- | :--- | :--- | :--- |
| `GET /api/v1/funnel` | **REST** | Postgres, Neo4j (`Graph 3`) | Fetch Kanban pipeline state (`Saved` → `Applied` → `Screen` → `Loop` → `Offer`) |
| `PATCH /api/v1/funnel/{job_id}` | **REST** | Postgres, Neo4j (`Graph 3`) | Update application stage, interview notes, and outcome metadata |
| `POST /api/v1/offers/compare` | **REST** | Postgres, Deterministic Python | Normalize base salary, target bonus, equity vesting schedules, commute/hybrid cost, and Career-Goal Alignment Score |
| `POST /api/v1/funnel/{job_id}/outreach` | **LLM (SSE)** | Frontier LLM, Neo4j (`Graph 3`), Postgres | Draft personalized recruiter follow-up messages or post-rejection retrospective analyses |

### 6. Global Copilot & HITL Commits

| Method & Path | Type | Backing Engine / Store | Responsibility |
| :--- | :--- | :--- | :--- |
| `POST /api/v1/copilot/chat` | **LLM (SSE)** | LangGraph, Redis Checkpointer, Scoped Tools | Context-aware career coaching, abstract intent translation, and 1-question micro-reflections; emits HITL `interrupt()` pills |
| `POST /api/v1/copilot/hitl/{thread_id}/resolve` | **REST** | LangGraph `interrupt()`, Postgres, Neo4j (`Graph 3`) | Deterministically commit or reject user-approved state changes (resume diffs, `:CareerGoal`, `:CareerDriver`, `EXCLUDES`) |

---

## Cross-Cutting Architectural Rules

1. **Zero LLM Math or Analytics:** Skill radars, ATS scoring, Skill ROI counterfactuals, offer equity normalization, and market analytics charts must remain 100% deterministic REST.
2. **Strict HITL Write Gate:** No LLM endpoint writes directly to persistent `Graph 3` or `ResumeVersion` storage. LLM endpoints propose diffs or confirmation pills and pause via `interrupt()`; only `POST /api/v1/copilot/hitl/{thread_id}/resolve` commits state.
3. **Semantic Cache First:** `POST /api/v1/jobs/ingest-url` and `GET /api/v1/jobs/{job_id}/fit-explanation` check the Redis Semantic Cache (`cosine >= 0.98`) before invoking any LLM.
4. **Tenant Isolation:** Every endpoint touching `Graph 3` or Postgres user tables injects the authenticated `candidate_id` from session/JWT context—never from untrusted client body parameters.
