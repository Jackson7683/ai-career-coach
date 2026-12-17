# AI Job-Matching & Skill-Graph Agent: Architecture & Build Blueprint

**Enterprise Technical Architecture & Implementation Specification**

## 1. Executive Summary & System Goals

The AI Job-Matching & Skill-Graph Agent is engineered as a long-term AI Job Finder + Career Coach platform designed to support professionals across both immediate, short-term job hunts and multi-year career progression. Beyond tactical application matching, the platform acts as an intelligent career navigator that continuously ingests unstructured job postings, computes candidate-to-market fit against an enterprise Skill-Graph Ontology, and synthesizes verifiable, zero-hallucination resumes and structured gap analyses.

Crucially, the platform adapts dynamically to each user's unique career goals and personal preference weights—whether an individual is prioritizing maximizing compensation, spearheading high-impact technical and product innovations, expanding Staff+ engineering leadership scope, or optimizing for work-life balance and geographic flexibility.

Traditional ATS optimization tools suffer from unbounded generation drift, keyword stuffing, and an inability to model technical equivalence (such as recognizing that high-throughput Sybase streaming directly informs modern PostgreSQL or Kafka pipeline requirements). This system addresses these issues via an architecture built on 9 foundational AI engineering pillars:

* **Pillar 1: Knowledge Graph & Ontology Layer**: Neo4j-backed graph schema representing bidirectional skill transferability, hierarchical competence trees, and explicit exclusion constraints.

* **Pillar 2: Modern Data Warehousing & ETL**: Decoupled S3 raw lakehouse, Amazon Redshift dimensional store, and vector embeddings for full-fidelity lineage.

* **Pillar 3: Hybrid Retrieval (Lexical + Dense Vector)**: BM25 alongside dense vector indexes fused through Reciprocal Rank Fusion (RRF) with opt-in reranking.

* **Pillar 4: Reflexion RAG & Evaluator-Optimizer Engine**: Multi-stage LangGraph state machine enforcing bounded self-correction loops until deterministic zero-hallucination constraints are met.

* **Pillar 5: Stateful Memory & Model Context Protocol (MCP)**: Checkpointed execution graphs integrated with standardized, decoupled MCP microservices for parsing, ingestion, and ATS validation.

* **Pillar 6: Semantic Layer & Visual Analytics**: Headless metric definitions (dbt MetricFlow) powering deterministic dynamic data visualizations.

* **Pillar 7: Production Safety & Defense-in-Depth**: Multi-stage indirect prompt injection mitigation, zero-trust content framing, PII masking, and schema validation.

* **Pillar 8: Enterprise AWS Infrastructure**: Containerized microservices on AWS ECS Fargate, provisioned via Terraform with secure networking topologies.

* **Pillar 9: Continuous Evaluation & Observability**: LangSmith tracing coupled with automated CI/CD evaluation gates (Ragas/TruLens) blocking builds on any metric degradation.

## 2. Monorepo Repository Structure

The platform is maintained within an enterprise monorepo using Turborepo and UV workspace tooling:

```
├── .github/
│   └── workflows/
│       ├── evals.yml                # Automated Ragas regression gates on pull requests
│       └── deploy-ecs.yml           # Blue/Green deployment to AWS ECS Fargate
├── apps/
│   ├── api/                         # FastAPI Core Service
│   │   ├── src/
│   │   │   ├── agents/              # LangGraph state machines, nodes, and evaluators
│   │   │   ├── cache/               # Redis semantic cache & checkpointer clients
│   │   │   ├── core/                # App configuration, security contexts, dependencies
│   │   │   ├── guardrails/          # Input sanitizers, injection scrubbers, PII masks
│   │   │   └── routes/              # REST controllers & SSE streaming endpoints
│   │   ├── Dockerfile
│   │   └── pyproject.toml
│   └── web/                         # React + TypeScript Frontend
│       ├── src/
│       │   ├── components/          # Skill-Gap Heatmap, Match Radar, Bullet Diff View
│       │   ├── hooks/               # SSE event listeners, LangGraph streaming hooks
│       │   └── pages/               # Analytics Dashboard, Pipeline Monitor, Live Tailor
│       ├── Dockerfile
│       └── package.json
├── pipelines/                       # Data Orchestration (Apache Airflow)
│   ├── dags/
│   │   ├── ats_ingestion_dag.py     # Public ATS scraping, deduplication, and S3 land
│   │   └── warehouse_sync_dag.py    # Redshift & Vector ETL processing jobs
│   └── transform/                   # Pydantic parsing schemas and sanitization scripts
├── ontology/                        # Knowledge Graph & Semantic Modeling
│   ├── cypher/
│   │   ├── schema.cypher            # Node/Edge constraint definitions
│   │   └── seed_transferability.cql # Skill transferability weights & aliases
│   └── semantic_layer/
│       └── metrics.yaml             # dbt MetricFlow definitions for analytical queries
├── mcp_servers/                     # Standalone Model Context Protocol Implementations
│   ├── job_fetcher/                 # Ingestion connector for ATS APIs (Ashby, Greenhouse)
│   ├── resume_parser/               # Deterministic PDF/Docx parser to structural JSON
│   └── ats_scorer/                  # Headless keyword coverage and section alignment engine
├── evals/                           # Evaluation Suite & Benchmarking
│   ├── golden_dataset/              # 30+ production ground-truth JDs and verified bullet mappings
│   ├── run_evals.py                 # TruLens / Ragas assertion runner
│   └── synthetic_generator.py       # Adversarial prompt-injection test cases
└── infra/                           # Infrastructure as Code
    ├── docker-compose.yml           # Local development stack (LocalStack, Neo4j, Redis, pgvector)
    └── terraform/                   # Production AWS configurations
        ├── modules/                 # ECS, Redshift, S3, ElastiCache, Networking
        ├── main.tf
        └── variables.tf


```

## 3. Data Warehouse & Input Pipeline (Pillar 2)

The data pipeline ingests, structures, indexes, and warehouses job postings from multiple sources while protecting downstream systems from tainted data.

### Ingestion & Deduplication Pipeline

* **Ingestion Vectors**: Configured Airflow workers poll public ATS endpoints (Greenhouse, Lever, Ashby, USAJobs) alongside user-submitted raw JD URLs and PDF payloads. Direct scraping of bot-defended frontends is bypassed via authenticated ATS partner APIs and headless API-level extraction.

* **Deduplication Architecture**: Postings undergo SHA-256 fingerprinting on normalized token sequences (`[Company] + [Normalized Job Title] + [Cleaned Description Text]`). Duplicate records update metadata tracking (`last_seen_timestamp`, `frequency_index`) without creating duplicate downstream processing jobs.

* **Company & ATS Board Discovery (`company_discovery_dag.py`)**: A weekly discovery DAG populates and maintains `dim_companies` (`company_name`, `industry_sector`, `ats_provider`, `board_token`, `is_active`, `consecutive_failures`) using public directories (such as `yc-oss/api` and open ATS lists), public employer registries (S&P 500 / Fortune 1000 / SEC EDGAR), official open-data APIs (USAJobs), and crowdsourced user-pasted JD URLs—auto-pausing boards on consecutive 404s. While Greenhouse, Lever, and Ashby expose all departments (not just engineering), general-public coverage across non-tech industries (healthcare, retail, finance, government) is seeded via USAJobs API and public employer registries in MVP1, and expanded in MVP2 by adding Workday, iCIMS, BambooHR, and `robots.txt`-compliant `JobPosting` JSON-LD career-page connectors to `mcp-job-fetcher` (Adzuna is excluded unless a formal commercial license agreement is executed).

### Ingestion Flow Diagram

```
[Public ATS APIs / PDFs]
         │
         ▼
[Airflow Ingestion DAG] ──> [PII Masker & Injection Scrubber]
                                       │
                                       ▼
                       [S3 Raw Bucket (JSON/PDF)]
                                       │
                 ┌─────────────────────┴─────────────────────┐
                 ▼                                           ▼
      [dbt / Redshift Warehouse]                 [Pinecone / pgvector]
    (Structured Dimensions/Facts)            (Chunked 1536-dim Embeddings)


```

### Storage Split

| Storage Layer | Engine / Technology | Payload & Data Schema | Primary Access Pattern | 
| ----- | ----- | ----- | ----- | 
| **Raw Lakehouse** | Amazon S3 (Encrypted KMS) | Immutable raw JSON API responses, source PDF snapshots, versioned resume artifacts. | Batch reads for backfills; replay audits; source-of-truth cold storage. | 
| **Analytical Store** | Amazon Redshift Serverless (Postgres locally) | Star-schema dimensional model: `dim_skills`, `dim_companies`, `fact_job_postings`, `fact_match_runs`. | Aggregations via MetricFlow; Text-to-Query analytics; market demand trends. | 
| **Vector Index** | Pinecone Enterprise (`pgvector` locally) | 1536-dimension `gemini-embedding-2` vectors representing atomic resume bullets and JD requirements. | Approximate Nearest Neighbor (ANN) cosine similarity search for dense retrieval. | 

## 4. Ontology Layer & Knowledge Graph (Pillar 1)

Dense vector search alone cannot reliably handle negative constraints (e.g., verifying a candidate has *never* worked with a technology) or directional equivalence (e.g., skill transferability). The system addresses this with a Neo4j knowledge graph.

### Neo4j Graph Schema Specification

The graph topology decouples into three specialized sub-graphs that cleanly separate shared global taxonomies and market realities from private candidate state, enabling general-public extensibility across tech and non-tech industries and supporting abstract, exploratory career goals:

* **Sub-Graph 1: Skill & Capability Graph (Shared Global Taxonomy)**: Generalized across tech, healthcare, finance, operations, and trades. Contains `:Skill` (`name`, `canonical_name`, `category`: technical/clinical/financial/operational/leadership, `industry_sector`), `:SkillCategory`, and `:Certification` (`name`, `issuing_body`, `is_mandatory_gate` for licensed roles like RN, CPA, Series 7, PMP, CDL-A). Structural edges include `[:ALIAS_OF]`, `[:BELONGS_TO]`, `[:TRANSFERS_TO {weight, justification}]`, and `[:COMPLEMENTS]`.

* **Sub-Graph 2: Market & Career Path Graph (Shared Global Market State)**: Models live market structures via `:Company`, `:JobPosting` (with `industry_sector`, linked via `(:JobPosting)-[:POSTED_BY]->(:Company)`), `:CareerTrack`, `:RoleArchetype` (placed on a ladder via `(:RoleArchetype)-[:PART_OF_TRACK {rung}]->(:CareerTrack)`, rung 1 = entry, and linked via `[:PROGRESSES_TO {typical_years, key_delta_skills}]` and `[:REQUIRES_CREDENTIAL]->(:Certification)`), and canonical `:CareerDriver` nodes (e.g., *Public Visibility*, *IC Longevity*, *Low Burnout*, *People Management*, *High Equity Upside*, *Social Impact*) connected via `(:RoleArchetype)-[:OFFERS_DRIVER]->(:CareerDriver)`. Rich narrative role profiles are embedded in Pinecone/`pgvector` rather than adding brittle boolean columns to Neo4j.

* **Sub-Graph 3: User Identity & Career State Graph (Candidate Private Workspace)**: Strictly scoped per `$candidate_id`. `:CareerGoal` supports nullable `target_title`, storing `raw_intent`, `goal_mode` (`"exploring"` | `"concrete_role"` | `"directional"` | `"outcome_driven"` | `"sustain_and_deepen"`), universal numeric weights (`weight_compensation`, `weight_stability_longevity`, `weight_leadership_scope`, `weight_work_life_balance`), `[:SEEKS_DRIVER {priority}]->(:CareerDriver)`, and optional resolved `[:MAPS_TO {confidence, fit_reason}]->(:RoleArchetype)`. Isolates private candidate history via `:Experience`, `:ResumeVersion`, `:ResumeBullet` (storing `embedding_id` while vectors live in Pinecone/`pgvector`), `[:DEMONSTRATES]`, `[:HOLDS_CREDENTIAL]`, hard `[:EXCLUDES]` boundaries, and `[:JOB_INTERACTION]`.

```
// Core Constraints (12 Unique Constraints; :Experience intentionally unconstrained for per-resume-version flexibility)
CREATE CONSTRAINT FOR (c:Candidate) REQUIRE c.id IS UNIQUE;
CREATE CONSTRAINT FOR (s:Skill) REQUIRE s.name IS UNIQUE;
CREATE CONSTRAINT FOR (sc:SkillCategory) REQUIRE sc.name IS UNIQUE;
CREATE CONSTRAINT FOR (cert:Certification) REQUIRE cert.name IS UNIQUE;
CREATE CONSTRAINT FOR (ct:CareerTrack) REQUIRE ct.id IS UNIQUE;
CREATE CONSTRAINT FOR (ra:RoleArchetype) REQUIRE ra.id IS UNIQUE;
CREATE CONSTRAINT FOR (cd:CareerDriver) REQUIRE cd.name IS UNIQUE;
CREATE CONSTRAINT FOR (co:Company) REQUIRE co.id IS UNIQUE;
CREATE CONSTRAINT FOR (j:JobPosting) REQUIRE j.id IS UNIQUE;
CREATE CONSTRAINT FOR (b:ResumeBullet) REQUIRE b.id IS UNIQUE;
CREATE CONSTRAINT FOR (g:CareerGoal) REQUIRE g.id IS UNIQUE;
CREATE CONSTRAINT FOR (rv:ResumeVersion) REQUIRE rv.id IS UNIQUE;

// Multi-Sector Lookup Indexes
CREATE INDEX FOR (s:Skill) ON (s.industry_sector);
CREATE INDEX FOR (s:Skill) ON (s.canonical_name);
CREATE INDEX FOR (j:JobPosting) ON (j.industry_sector);

// Sub-Graph 1 & 2: Global Taxonomies, Certifications, Progression & Drivers
(:Certification {name: "PMP", issuing_body: "PMI", is_mandatory_gate: true})
(:Certification {name: "CPA", issuing_body: "AICPA", is_mandatory_gate: true})

(:RoleArchetype {id: "ra_lead_swe", title: "Lead Systems Engineer", industry_sector: "Technology"})
  -[:PROGRESSES_TO {typical_years: 3.5, key_delta_skills: ["Multi-Org Architecture", "Executive Alignment"]}]->
  (:RoleArchetype {id: "ra_staff_swe", title: "Staff Distributed Systems Engineer", industry_sector: "Technology"})

(:RoleArchetype {id: "ra_staff_swe"})-[:PART_OF_TRACK {rung: 4}]->(:CareerTrack {id: "track_backend", name: "Backend & Distributed Systems"})

(:RoleArchetype {id: "ra_staff_swe"})-[:OFFERS_DRIVER]->(:CareerDriver {name: "IC Longevity"})
(:RoleArchetype {id: "ra_staff_swe"})-[:OFFERS_DRIVER]->(:CareerDriver {name: "High Equity Upside"})

// Sub-Graph 3: Candidate Private State, Abstract Goal Mode & Driver Seeking
(:Candidate {id: "cand_01", name: "Candidate Profile"})
  -[:PURSUES]->(:CareerGoal {
      id: "goal_01",
      horizon: "medium-term",
      goal_mode: "outcome_driven",
      raw_intent: "Transition to high-leverage technical leadership without direct people management burnout",
      target_title: null,
      weight_compensation: 0.85,
      weight_stability_longevity: 0.70,
      weight_leadership_scope: 0.80,
      weight_work_life_balance: 0.65
  })
  -[:SEEKS_DRIVER {priority: 1}]->(:CareerDriver {name: "IC Longevity"})
  -[:SEEKS_DRIVER {priority: 2}]->(:CareerDriver {name: "Low Burnout"})
  -[:MAPS_TO {confidence: 0.91, fit_reason: "High concurrency depth aligns with Staff IC scope"}]->
  (:RoleArchetype {id: "ra_staff_swe"})

// Candidate Credentials & Versioned Resumes (storing embedding_id)
(:Candidate {id: "cand_01"})
  -[:HOLDS_CREDENTIAL {issued_date: "2023-05-10"}]->(:Certification {name: "PMP"})
  -[:OWNS_VERSION]->(:ResumeVersion {
      id: "rv_v3_quant",
      version_tag: "v3-HedgeFund-Master",
      ats_score: 92.5,
      skill_graph_match_score: 0.88,
      impact_density_score: 0.84,
      created_at: "2025-02-15T10:00:00Z"
  })
  -[:CONTAINS]->(:ResumeBullet {id: "b_109", embedding_id: "vec_b_109", text: "Engineered ultra-low-latency FIX processing engine in Java Vert.x..."})

// Candidate History & Skills
(:Candidate {id: "cand_01"})
  -[:HELD]->(:Experience {company: "Morgan Stanley", role: "VP Engineering", tenure_months: 48})
  -[:CONTAINS]->(:ResumeBullet {id: "b_109"})
  -[:DEMONSTRATES {proficiency: "Expert", years_applied: 4}]->(:Skill {name: "Java Vert.x"})

// Job Interactions & Engagement History
(:Candidate {id: "cand_01"})
  -[:JOB_INTERACTION {type: "SAVED", timestamp: "2025-02-16T14:30:00Z"}]->(:JobPosting {id: "jd_884"})
  -[:JOB_INTERACTION {type: "LIKED", timestamp: "2025-02-16T14:32:00Z", fit_notes: "Strong comp & high concurrency"}]->(:JobPosting {id: "jd_884"})
  -[:JOB_INTERACTION {type: "APPLIED", resume_version_id: "rv_v3_quant", timestamp: "2025-02-18T09:15:00Z"}]->(:JobPosting {id: "jd_884"})

// Ontological Skill Transferability & Aliases
(:Skill {name: "Sybase"})
  -[:TRANSFERS_TO {weight: 0.85, justification: "Relational ACID transaction handling, ANSI SQL, schema design"}]->
  (:Skill {name: "PostgreSQL"})

(:Skill {name: "Java Vert.x"})
  -[:TRANSFERS_TO {weight: 0.90, justification: "Non-blocking event loop paradigms, async concurrency"}]->
  (:Skill {name: "Async Concurrency"})

// Negative Constraint Enforcement
(:Candidate {id: "cand_01"})
  -[:EXCLUDES {reason: "Zero enterprise production experience; strictly academic knowledge", verified_date: "2025-01-01"}]->
  (:Skill {name: "Solidity"})

// Target Job Posting Mapping
(:JobPosting {id: "jd_884", role: "Staff Distributed Systems Engineer", industry_sector: "Technology"})
  -[:REQUIRES {level: "required", min_years: 5}]->(:Skill {name: "PostgreSQL"})


```

### Multi-Sector Seed Taxonomy & Weight Calibration (P2-2)

* **Target Seed Footprint**: `seed_transferability.cql` targets \~10–12 `:SkillCategory` nodes, \~80–120 canonical `:Skill` nodes (`category`, `industry_sector`), \~40–60 `[:ALIAS_OF]` edges, \~15–20 `:Certification` gates, \~8–10 `:CareerDriver` nodes, \~18–25 `:RoleArchetype` nodes across 5 `:CareerTrack` ladders, and \~50–70 curated directional `[:TRANSFERS_TO]` edges.

| Industry Sector | Sample Canonical `:Skill` Nodes | `:Certification` Gates | Sample `:CareerTrack` / `:RoleArchetype` Ladder | 
| ----- | ----- | ----- | ----- | 
| **`tech`** | Distributed Systems, PostgreSQL, Sybase, Java Vert.x, Kafka, AWS Kinesis, MLOps Infra | AWS Solutions Architect, CKA, CISSP | Backend Systems: Senior SWE → Lead Systems Engineer → Staff Distributed Systems Engineer | 
| **`finance`** | GAAP Accounting, FP&A, Financial Modeling, FIX Protocol, General Ledger, Variance Analysis | CPA, Series 7, Series 63, CFA | Corporate Finance: Senior Financial Analyst → FP&A Manager → Director of Strategic Finance | 
| **`healthcare`** | Epic EHR, EHR Systems, ICU Critical Care, Patient Triage, Medication Administration, HIPAA | RN License, BSN, BLS/ACLS, NP Certification | Clinical Nursing: Registered Nurse (Staff RN) → Charge Nurse / Clinical Specialist → Nurse Manager | 
| **`operations`** | Fleet Routing, Warehouse Automation, Supply Chain Logistics, Freight Dispatch, DOT Safety | CDL-A, Six Sigma Green/Black Belt, CSCP | Supply Chain Operations: Logistics Coordinator → Distribution Center Supervisor → Ops Director | 
| **`cross_sector`** | Agile Project Delivery, Vendor Management, Technical Writing, Developer Advocacy, Risk Analysis | PMP, PMI-ACP, ITIL Foundation | Program Leadership: Technical Project Manager → Senior TPM → Director of PMO | 

* **`[:TRANSFERS_TO]` Weight Calibration Rubric**:

  * **`0.85–0.95` (Same Core Paradigm)**: Near-isomorphic equivalence (`Sybase -> PostgreSQL 0.85`, `Java Vert.x -> Async Concurrency 0.90`, `Epic EHR -> EHR Systems 0.95`).

  * **`0.65–0.80` (Strong Adjacent Transfer)**: High conceptual overlap (`Kafka -> AWS Kinesis 0.80`, `ICU Critical Care -> Patient Triage 0.80`, `GAAP Accounting -> FP&A 0.75`).

  * **`0.40–0.60` (Foundational Bridge)**: Structural foundation requiring domain ramp-up (`Distributed Systems -> MLOps Infra 0.55`, `Technical Writing -> Developer Advocacy 0.55`).

  * **`< 0.40` (Weak / Reverse Asymmetric)**: Non-reciprocal or marginal overlap (`PostgreSQL -> Sybase 0.30`).

* **Visual Audit**: Kineviz (GraphXR) Individual (`$0` non-production) can be connected to local Neo4j during Phase 2 to visually audit orphan `:Skill` islands, asymmetric transfer arrows, and `:CareerDriver` reachability, while production React UI uses Visx + React Flow / NVL behind FastAPI.

### Semantic Layer (dbt MetricFlow Definitions)

#### Semantic Models (`semantic_models.yml`)

| Semantic Model | Backing Entities / Tables | Dimensions & Attributes | Primary Measures | 
| ----- | ----- | ----- | ----- | 
| **`job_postings_sm`** | `fact_job_postings` + `dim_companies` | `industry_sector`, `work_mode`, `seniority_level`, `posted_date` | `total_tracked_jobs`, `remote_jobs_count` | 
| **`job_skill_demand_sm`** | `bridge_job_skills` + `dim_skills` | `skill_name`, `skill_category`, `industry_sector`, `demand_date` | `active_skill_demand_count`, `missing_skill_instance_count` | 
| **`match_runs_sm`** | `fact_match_runs` | `job_track`, `candidate_id`, `match_date` | `match_score_value`, `total_match_runs` | 

#### MetricFlow Metric Definitions (`metrics.yaml`)

```
# ontology/semantic_layer/metrics.yaml
version: 2
metrics:
  - name: avg_match_score_by_track
    description: "Average deterministic candidate match score grouped by career track"
    type: simple
    type_params:
      measure: match_score_value
    filter: |
      job_track IN ('Big Tech', 'Hedge Fund / Prop', 'AI / FDE', 'Tier-1 Banking')

  - name: top_missing_skills_30d
    description: "Frequency of required skills appearing in target JDs with no candidate coverage"
    type: cumulative
    type_params:
      measure: missing_skill_instance_count
      window: 30 days

  - name: remote_hybrid_ratio
    description: "Ratio of purely remote vs hybrid vs on-site roles across tracked JDs"
    type: ratio
    type_params:
      numerator: remote_jobs_count
      denominator: total_tracked_jobs

  - name: skill_market_unlock_rate
    description: "Active JobPosting count requiring a target skill_name within industry_sector, powering Module 6 Skill ROI"
    type: simple
    type_params:
      measure: active_skill_demand_count


```

## 5. Hybrid Search & Reflexion RAG Architecture (Pillars 3 & 4)

Tailoring a resume requires both lexical precision (e.g., matching a requirement for "Kafka") and semantic breadth (e.g., connecting distributed message broker experience). This is handled through a hybrid retrieval pipeline paired with an Evaluator-Optimizer Reflexion loop.

### Hybrid Retrieval Pipeline

1. **Decomposition & Extraction**: Target JDs pass through an extraction pass that generates a structured JSON schema isolating required tools, domain constraints, and leadership competencies.

2. **Dual-Channel Search Execution**:

   * *Sparse Retrieval (BM25)*: Exact-match index scores candidate bullets against rare domain tokens (`Sybase`, `eBPF`, `FIX Protocol`, `CUDA`).

   * *Dense Retrieval (Pinecone / `pgvector`)*: Embeddings retrieve semantically aligned accomplishments using different terminology.

3. **Reciprocal Rank Fusion (RRF)**:

   $$
   RRF\_Score(d \in D) = \sum_{m \in M} \frac{1}{k + r_m(d)}
   $$

   Where $k = 60$, $M = \{BM25, Dense\}$, and $r_m(d)$ is the document rank within search model $m$.

4. **Default RRF Top-K Truncation & Opt-In Reranker (Updated per PR #13 Benchmark)**: **BM25 + Dense Vector + RRF (`k=60`) with Top-K truncation (top 10–15 chunks)** is the default production retrieval path, while `bge-reranker-large` (`RERANKER_PROVIDER=bge`, 2.3 GB ONNX) is opt-in only with no hardcoded `0.70` cut-off.

   * **PR #13 Benchmark Results** (`evals/retrieval_bench/sample_jds.json`: 10 multi-sector JDs across tech, healthcare, finance, and retail; 40 requirement clauses against 60 bullets from 6 candidates, using `gemini-embedding-2`):

     * `bm25`: precision@3 `0.887`, MRR `0.925`, recall@5 `0.925`

     * `dense`: precision@3 `0.988`, MRR `1.000`, recall@5 `0.988`

     * `hybrid (default)`: precision@3 `0.950`, MRR `0.969`, recall@5 `0.988`

     * `hybrid + bge (0.70 cut-off)`: precision@3 `0.150`, MRR `0.175`, recall@5 `0.150` (eliminated all results for 33 of 40 requirements)

     * `hybrid + bge (no cut-off)`: precision@3 `0.938`, recall@5 `0.963` (\~3s/query on CPU)

   * **Root Cause & Production Design**: `bge-reranker-large` is calibrated for passage-style QA, not short `(JD requirement clause, resume bullet)` pairs—where true-positive sigmoid scores had a median of `0.13` (vs. `< 0.001` for negatives). Dropping it from the default path preserves `0.950` precision@3, avoids \~3s CPU latency, and keeps `apps/api` lean for `0.5 vCPU / 1 GB` ECS Fargate tasks.

   * **Future Revisit Criteria**: Only re-enable reranking (preferably via a hosted rerank API or `P2-6`-calibrated recall-floor/relative-drop threshold, never hardcoded `0.70`) if per-user bullet pools exceed `500+` items, fine-grained ownership/negation disambiguation is needed, or Frontier LLM context compression is required at `10,000+` DAU.

### LangGraph Reflexion Workflow State Machine

```
                  ┌────────────────────────┐
                  │   Target JD Ingestion  │
                  └───────────┬────────────┘
                              │
                              ▼
                  ┌────────────────────────┐
                  │    Gap Analyzer Node   │ ◄─────────────────────────┐
                  └───────────┬────────────┘                           │
                              │                                        │
                              ▼                                        │
                  ┌────────────────────────┐                           │
                  │ Tailoring Writer Node  │                           │
                  └───────────┬────────────┘                           │
                              │                                        │
                              ▼                                        │
                  ┌────────────────────────┐                           │
                  │ Faithfulness Critic    │                           │
                  │   (Self-Reflection)    │                           │
                  └───────────┬────────────┘                           │
                              │                                        │
                   Is Faithfulness == 1.0?                             │
                   AND No EXCLUDES Violated?                           │
                   AND Iterations <= 3?                                │
                              │                                        │
                     No (Structured Critique) ─────────────────────────┘
                              │
                     Yes (Pass)
                              │
                              ▼
                  ┌────────────────────────┐
                  │   HITL Gate (Pause)    │
                  │   LangGraph interrupt  │
                  └───────────┬────────────┘
                              │
                         User Approves
                              │
                              ▼
                  ┌────────────────────────┐
                  │ Final Resume Exported  │
                  └────────────────────────┘


```

### Graph Execution Implementation

```
from typing import TypedDict, List, Dict, Any
from langgraph.graph import StateGraph, END
from langgraph.types import interrupt

class ReflexionState(TypedDict):
    jd_raw: str
    target_role: str
    extracted_requirements: List[str]
    retrieved_bullets: List[Dict[str, Any]]
    transferable_skills: List[Dict[str, Any]]
    excluded_skills: List[str]
    tailored_draft: Dict[str, Any]
    critique_history: List[str]
    faithfulness_score: float
    iteration_count: int
    is_approved: bool

def gap_analyzer_node(state: ReflexionState) -> Dict[str, Any]:
    # Query Neo4j for exact matches, transfers, and exclusions
    # Executes Hybrid RAG against ResumeBullet collection
    return {
        "extracted_requirements": ["PostgreSQL", "Async Concurrency"],
        "transferable_skills": [{"from": "Sybase", "to": "PostgreSQL", "weight": 0.85}],
        "excluded_skills": ["Solidity"],
        "iteration_count": state.get("iteration_count", 0) + 1
    }

def tailoring_writer_node(state: ReflexionState) -> Dict[str, Any]:
    # Grounded generation using ONLY retrieved_bullets and transferable_skills
    return {
        "tailored_draft": {
            "summary": "Distributed systems engineer with deep expertise in transactional data stores...",
            "bullets": [
                "Architected high-throughput relational persistence tier, leveraging Sybase-to-PostgreSQL paradigms..."
            ]
        }
    }

def faithfulness_critic_node(state: ReflexionState) -> Dict[str, Any]:
    violations = []
    draft_text = str(state["tailored_draft"])
    for skill in state["excluded_skills"]:
        if skill.lower() in draft_text.lower():
            violations.append(f"Hard constraint violation: excluded skill '{skill}' detected.")
    if violations:
        return {
            "faithfulness_score": 0.0,
            "critique_history": state["critique_history"] + ["; ".join(violations)]
        }
    return {"faithfulness_score": 1.0}

def route_critique(state: ReflexionState) -> str:
    if state["faithfulness_score"] == 1.0:
        return "human_approval"
    if state["iteration_count"] >= 3:
        return "human_approval"
    return "tailor_writer"

def hitl_gate_node(state: ReflexionState) -> Dict[str, Any]:
    user_decision = interrupt({
        "task": "Review Tailored Resume",
        "draft": state["tailored_draft"],
        "faithfulness": state["faithfulness_score"],
        "critique_log": state["critique_history"]
    })
    return {"is_approved": user_decision.get("approved", False)}

builder = StateGraph(ReflexionState)
builder.add_node("gap_analyzer", gap_analyzer_node)
builder.add_node("tailor_writer", tailoring_writer_node)
builder.add_node("critic", faithfulness_critic_node)
builder.add_node("human_approval", hitl_gate_node)
builder.set_entry_point("gap_analyzer")
builder.add_edge("gap_analyzer", "tailor_writer")
builder.add_edge("tailor_writer", "critic")
builder.add_conditional_edges("critic", route_critique, {
    "tailor_writer": "tailor_writer",
    "human_approval": "human_approval"
})
builder.add_edge("human_approval", END)
workflow = builder.compile()


```

## 6. Memory Architecture & Model Context Protocol (MCP)

### Memory Hierarchy

```
┌────────────────────────────────────────────────────────┐
│ Short-Term Execution Memory (Redis / Postgres)         │
│ • LangGraph State Snapshots & Checkpoints              │
│ • Active Multi-Turn Interactive Resume Revision Diffs  │
│ • In-Flight Reflection and Critic Trajectories         │
└───────────────────────────────────┬────────────────────┘
                                    │ Hydrates Context
                                    ▼
┌────────────────────────────────────────────────────────┐
│ Long-Term Semantic Memory (PostgreSQL / Redshift)      │
│ • Career Goals: Short- & Long-Term Horizon Milestones  │
│ • Dynamic Preference Weights (Comp vs Impact vs WLB)   │
│ • Versioned Resumes (ATS scores, match & impact rates) │
│ • Job Interactions (SAVED, LIKED, APPLIED histories)   │
│ • Candidate Identity Constraints & EXCLUDES Edges      │
│ • Target Tracks & Geographic Preferences               │
└────────────────────────────────────────────────────────┘


```

### Model Context Protocol (MCP) Service Implementations

```
                 ┌─────────────────────────────────┐
                 │       FastAPI Orchestrator      │
                 └──────┬──────────┬──────────┬────┘
                        │          │          │
        JSON-RPC / stdio│          │          │
      ┌─────────────────┘          │          └─────────────────┐
      ▼                            ▼                            ▼
┌──────────────┐          ┌──────────────────┐          ┌───────────────┐
│  MCP Server  │          │    MCP Server    │          │  MCP Server   │
│  job-fetcher │          │  resume-parser   │          │  ats-scorer   │
└──────────────┘          └──────────────────┘          └───────────────┘


```

* `mcp-job-fetcher`: Ingests a raw URL, navigates potential JS challenges via headless browser runtime, extracts inner-frame text content, and returns a sanitized Pydantic document structure.

* `mcp-resume-parser`: Converts arbitrary uploaded PDF or DOCX files into a structured JSON payload with distinct `Experience`, `Education`, and `ResumeBullet` entries.

* `mcp-ats-scorer`: Out-of-process engine that evaluates keyword coverage, formatting compatibility, and structural parsing efficiency against commercial ATS guidelines.

## 7. AI-Backed Data Visualization UI & Core Functional Modules

The presentation layer is implemented in React 18 and TypeScript, integrating analytical metrics with streaming updates from agent Reflexion loops.

### Cross-Cutting UI Component: Global Context-Aware Helper Agent Chat

* **Persistent Copilot Drawer**: Omni-present conversational copilot accessible across all application screens, dynamically bound to client-side view state.

* **Progressive Discovery & 1-Question Micro-Reflections**: Executes a progressive, zero-interrogation goal discovery model—weaving at most one contextual, observant micro-reflection after delivering useful concrete output.

* **1-Tap Inline HITL Crystallization**: Presents inline 1-tap confirmation cards (e.g., `[Confirm: Prioritize IC Longevity]` or `[Confirm: Exclude Solidity]`) backed by LangGraph `interrupt()` to commit insights into verified `Graph 3` state.

* **Scoped Tool Execution & HITL Safety Gates**: All persistent state modifications are strictly gated by interactive HITL approval cards.

### Module 1: Resume Center

* **Version Management & Scoring**: Track-specific resumes scored across ATS keyword coverage, Skill-Graph match score, and quantifiable impact density.

* **Interactive Reflexion Tailoring Chatbot**: Side-by-side live diff view articulating *what* changed and *why*, gated by HITL approval.

### Module 2: Career Center

* **Value-First, Zero-Form Entry & Goal Evolution**: Eliminates mandatory upfront multi-question onboarding forms or MBTI/TurboTax-style questionnaires. Users upload a resume or paste a job URL for instant value while `:CareerGoal` initializes as `goal_mode: "exploring"`.

* **Behavioral Signal Inference Buffer**: Passively aggregates Job Markets interactions (`SAVED`, `LIKED`, skipped roles, salary filters) into an ephemeral buffer strictly decoupled from verified `Graph 3` ground truth until confirmed.

* **Goal & Achievement Tracking**: Manages concrete or directional goals, universal preference weights, and verified certifications (`RN`, `CPA`, `PMP`, `Series 7`).

* **Path Evaluation & Illustrative Graphs**: `<SkillGapRadar />` (Visx), Career Trajectory & Milestone Graph (React Flow / NVL), and Goal-Alignment Scorecard.

### Module 3: Job Markets

* **Resume-Driven Recommendations with Reasoning**: Hybrid RAG + Skill-Graph traversals with transparent fit explanations.

* **Liked/Applied Tracking & Goal-Alignment Coaching**: Surfaces trade-offs against stated goals.

* **1-Click Job-to-Resume Tailoring**: Launches Resume Center Reflexion workflow pre-populated with target requirements.

* **Market Breakdown & Trend Analytics**: Redshift Semantic Layer (MetricFlow) dashboards.

### Module 4: Interview Prep & Story Bank (STAR + Gap Defense)

* **Automated Role-Specific Interview Preparation**: Synthesizes verified `ResumeBullet` nodes into STAR behavioral stories.

* **Gap Defense & Technical Drills**: Anticipates gap-probing questions paired with `[:TRANSFERS_TO]` talking points and system design drills.

### Module 5: Application Funnel, Offer Comparator & Retrospective Coach

* **Funnel Tracking & Outreach Optimization**: Kanban pipeline (`Saved` → `Applied` → `Screen` → `Loop` → `Offer`), personalized follow-ups, and post-rejection retrospectives.

* **Offer & Trade-Off Comparator**: Normalizes base, bonus, equity vesting, commute/hybrid cost, and Career-Goal Alignment Scores.

### Module 6: Skill ROI & Learning Advisor

* **Counterfactual Skill Value Modeling**: Simulates incremental roles unlocked (`>= 80%` match threshold) via Redshift + Neo4j Skill Graph.

### Future Backlog (Optional): Warm-Intro & Network Mapper

* **First-Party Network Traversal**: Ingests user-exported LinkedIn `Connections.csv` (zero scraping) to map first-degree referral paths.

## 8. Observability, Safety, Semantic Caching & CI/CD (Pillars 7 & 9)

### Comprehensive Observability Stack

* **LangSmith & Arize Phoenix Instrumentation**: OpenInference trace telemetry capturing TTFT, ITL, per-node latency/token spend, and Critic context windows.

### CI/CD Automated Evaluation Gate (Ragas & TruLens)

```
# evals/run_evals.py
import pytest
from ragas import evaluate
from ragas.metrics import faithfulness, answer_relevancy, context_precision
from datasets import load_dataset

def test_eval_regression_gate():
    golden_dataset = load_dataset("json", data_files="evals/golden_dataset/prod_cases.json")["train"]
    results = evaluate(
        dataset=golden_dataset,
        metrics=[faithfulness, answer_relevancy, context_precision]
    )
    assert results["faithfulness"] == 1.0, (
        f"Regression Gate Failed! Faithfulness is {results['faithfulness']}. "
        "Absolute zero-hallucination tolerance violated (must be 1.0)."
    )
    assert results["context_precision"] >= 0.85, (
        f"Context precision degraded below production limit: {results['context_precision']}"
    )


```

### Safety Guardrails & Defense-in-Depth

* **Prompt-Injection Scrubber**: Strips adversarial instructions, invisible unicode tags, and zero-width spaces.

* **Zero-Trust Context Enclosure**: Wraps external JDs in `<untrusted_job_description>` XML isolation tags.

* **PII Masking Engine**: Presidio-backed PII redaction scrubs SSNs, home addresses, and phone numbers before cloud LLM calls.

### Redis Semantic Caching & Model Routing Topology

```
Incoming Extraction / Retrieval Request
                │
                ▼
   [Redis Semantic Cache Query]
      (Threshold: Cosine >= 0.98)
         ├── Match Found ───> Return Cached JSON Result (12ms)
         │
         └── Cache Miss ────> Route via Complexity Engine
                                    │
              ┌─────────────────────┴─────────────────────┐
              ▼                                           ▼
      [Lightweight Models]                       [Frontier Models]
    • Job Posting Extraction                   • Gap Analyzer Node
    • BM25 Keyword Parsing                     • Reflexion Faithfulness Critic
    • PII Redaction                            • Structured Resume Writer


```

## 9. AWS Deployment Topology & Phased Build Plan (Pillar 8)

### Target AWS Infrastructure Topology

```
                                [Internet Client]
                                        │
                                        ▼
                             [AWS Route 53 + WAF]
                                        │
                                        ▼
                         [Application Load Balancer]
                                        │
     ┌──────────────────────────────────┴──────────────────────────────────┐
     │ VPC Private Application Subnet                                      │
     │                                                                     │
     │  [AWS ECS Cluster (Fargate)]                                        │
     │   ├── Task: FastAPI Orchestrator (apps/api)                         │
     │   ├── Task: React UI Nginx (apps/web)                               │
     │   └── Task: Standalone MCP Services (mcp_servers/*)                 │
     │                                                                     │
     └───────┬──────────────────┬──────────────────┬─────────────────┬─────┘
             │                  │                  │                 │
             ▼                  ▼                  ▼                 ▼
      [Amazon S3]      [Amazon Redshift]   [ElastiCache]     [Pinecone]
       Raw Lakehouse    Serverless DWH      Redis Cluster     Vector Index


```

### 4-Phase Implementation Build Plan

* **Phase 1: Ingestion Pipeline & Hybrid Search Foundation**

  * Implement weekly `company_discovery_dag.py` and seed `dim_companies`.

  * Configure Airflow DAGs for Greenhouse, Lever, and Ashby ingestion.

  * Deploy Amazon S3 raw lakehouse buckets with KMS lifecycle rules.

  * Stand up local analytical Postgres and `pgvector` via `docker-compose.yml`.

  * Build the hybrid retrieval pipeline pairing BM25 keyword matching with dense vector search via Reciprocal Rank Fusion (`k=60`) as default, keeping `bge-reranker-large` opt-in (`RERANKER_PROVIDER=bge`) with no hardcoded `0.70` cut-off.

* **Phase 2: Neo4j Skill-Graph Ontology & Semantic Layer**

  * Deploy `ontology/cypher/schema.cypher` for the 3 decoupled sub-graphs (Skill & Capability, Market & Career Path, User Identity), including `:Certification`, `:CareerDriver`, `:RoleArchetype`, `:CareerTrack`, and abstract `:CareerGoal` (`raw_intent`, `goal_mode`, nullable `target_title`, `[:SEEKS_DRIVER]`, `[:MAPS_TO]`) while keeping vector embeddings out of Neo4j (`embedding_id` only).

  * Seed `ontology/cypher/seed_transferability.cql` with multi-sector `:Skill` nodes (`category`, `industry_sector`), `:Certification` gates (`RN`, `CPA`, `PMP`, `Series 7`), `:CareerDriver` nodes, and directional `[:TRANSFERS_TO]` weights.

  * Encode `EXCLUDES` edges and separate the behavioral preference buffer from verified `Graph 3` facts.

  * Deploy dbt MetricFlow `semantic_models.yml` and `metrics.yaml` (`avg_match_score_by_track`, `top_missing_skills_30d`, `remote_hybrid_ratio`, `skill_market_unlock_rate`), ensuring Phase 1 `pipelines/transform/` populates `industry_sector`, `work_mode`, and `seniority_level` on `fact_job_postings`.

* **Phase 3: LangGraph Reflexion Agent & MCP Tooling**

  * Build the LangGraph state machine incorporating Gap Analyzer, Writer, and Critic nodes.

  * Implement standalone MCP servers (`job-fetcher`, `resume-parser`, `ats-scorer`).

  * Wire `interrupt()` for human review into state checkpoints; add Redis checkpointer + long-term profiles.

* **Phase 4: UI, Hardening, CI/CD Gates & AWS ECS Deployment**

  * Build the React 18 frontend (Skill-Gap Radar, metric scorecards, live diff streaming).

  * Stand up Ragas CI gate (`Faithfulness == 1.0`), Presidio PII masking, injection scrubber, and Redis semantic caching.

  * Provision AWS resources via Terraform and deploy containers to ECS Fargate.

## 10. System Design Interview Defense Talking Points

1. **Architectural Justification: Knowledge Graph + Vector RAG vs. Pure Vector RAG**: Graphs natively represent directional, asymmetric equivalence (`Sybase -> PostgreSQL` at `0.85` vs. reverse `0.30`), enforce deterministic `EXCLUDES` negative constraints outside probabilistic retrieval, and support clean multi-hop structural queries.

2. **Hallucination Elimination (`Faithfulness == 1.0`)**: Grounded context-only generation in `tailoring_writer_node`, independent `faithfulness_critic_node` verification, Ragas CI regression gates, and mandatory LangGraph `interrupt()` HITL approval.

3. **Threat Modeling (Indirect Prompt Injection)**: Deterministic boundary sanitization, `<untrusted_job_description>` XML isolation, and strict Pydantic output schema enforcement.

## 11. Development, Staging & Production Runtime Cost Model

### Development Tooling & Agent Access Setup

* **Workflow Split**: Claude Code locally in the cloned monorepo for file edits, Docker, and Git commits; Gemini for system architecture, Cypher/SQL schema design, and code reviews.

* **Least-Privilege Access**: Gitignored `.env.local` for local keys; scoped IAM/AWS SSO role + GitHub Actions OIDC for Terraform/ECS; AWS Secrets Manager & GitHub Encrypted Secrets for staging.

### 8-Week (2-Month) Development & Staging Cost Estimate (Excluding Runtime)

| Cost Category | Lean / Local-First Dev (2 Months) | Full Cloud Staging (2 Months) | Notes & Pricing Basis | 
| ----- | ----- | ----- | ----- | 
| **Claude Code** | \$40 (Pro: $20/mo) | \$200 (Max: $100/mo) | Pro covers daily coding; Max adds 5x allowance + \$100/mo API credits. | 
| **Gemini CLI / API** | \$0 (Free API key) | \$0–$30/mo (Pay-as-you-go) | Free tier: 250 Flash req/day; paid Flash: \$0.30/1M in, $2.50/1M out. | 
| **AWS Compute & VPC** | \$0 (Local Docker) | \$70–$135/mo | ECS Fargate (0.5 vCPU/1 GB) \$15–$45/mo; ALB ($22/mo) + NAT ($33/mo). | 
| **Redshift, S3 & Redis** | \$0 (Local Postgres/Redis) | \$25–$80/mo | Redshift Serverless \$0 idle / $1.50/active hr; ElastiCache Valkey `t4g.micro` \$9.34/mo; S3 <$2/mo. | 
| **Neo4j, Pinecone & CI** | \$0 (Aura Free + Starter) | \$85–$115/mo | Neo4j AuraDB Pro \$65/GB-mo; Pinecone Builder $20/mo; GitHub Actions & LangSmith free tiers. | 

* **Lean Bootstrapped Total (2 Months):** \~\$40–$80 total.

* **Full Cloud Staging Total (2 Months):** \~\$400–$550 total (reducible via AWS Free Tier credits or omitting NAT Gateway in dev).

### Production Runtime Cost Projection (10 to 10,000 DAU)

Assuming the **68% Deterministic REST / 32% LLM-Backed** endpoint split (`API_SURFACE.md`), **no custom model training or fine-tuning** is required.

* **Workload Mix (5–10 LLM Queries/User/Day):** 60% Lightweight Tier (\~2,000 in / 400 out tokens) + 40% Frontier Tier (\~4,500 in / 1,000 out tokens). Blended average: **3,000 input + 640 output tokens** per LLM request.

* **Pricing Basis (Dec 2026):** Stack A — Claude Haiku 5.5 (\$0.10/$0.50 per 1M) + Sonnet 5.5 ($2.00/$10.00 per 1M); Stack B — Gemini 2.5 Flash ($0.30/$2.50 per 1M) + Gemini 4 Hydrogen ($1.50/$7.50 per 1M); Embeddings (`gemini-embedding-2` at \$0.20/1M standard, $0.10/1M batch) add $1–$55/mo.

* **Caching Impact:** Redis Semantic Cache (`cosine >= 0.98`) + provider Prompt Caching reduce effective LLM spend by \~30–40%.

| Scale Tier (DAU) | Monthly LLM Requests (5–10 q/day) | Post-Cache LLM + Embeddings Cost | AWS & Managed Infra | Total Monthly Operating Cost | Unit Cost / DAU / Mo | 
| ----- | ----- | ----- | ----- | ----- | ----- | 
| **10 DAU** *(Beta)* | 1,500 – 3,000 | \$7 – $16 | \$70 – $170 | **\$77 – $186 / mo** | \$7.70 – $18.60 | 
| **100 DAU** *(Launch)* | 15,000 – 30,000 | \$70 – $160 | \$230 – $340 | **\$300 – $500 / mo** | \$3.00 – $5.00 | 
| **1,000 DAU** *(Growth)* | 150,000 – 300,000 | \$700 – $1,600 | \$555 – $1,080 | **\$1,255 – $2,680 / mo** | \$1.26 – $2.68 | 
| **10,000 DAU** *(Scale)* | 1.5M – 3.0M | \$6,000 – $15,000 | \$1,900 – $3,840 | **\$7,900 – $18,840 / mo** | \$0.79 – $1.88 | 

## 12. Project Scope Boundary & Future Optionality (Post-MVP2)

### Explicit Scope Commitment: Project Ends at MVP2

This project's planned scope concludes at **MVP2 (Phases 1–4)**, delivering a complete B2C AI Job-Matching & Skill-Graph Career Coach powered by verified public ATS APIs and open-data connectors (Greenhouse, Lever, Ashby, Workday, iCIMS, BambooHR, USAJobs, and Schema.org `JobPosting` JSON-LD). **Direct employer-published JDs and B2B employer services are intentionally excluded from MVP1 and MVP2.**

### Why B2B Two-Sided Marketplace Features Are Deferred

* **Two-Sided Cold Start & GTM Split:** Employer portals require B2B sales and active candidate liquidity before they deliver value.

* **Engineering & Compliance Bloat:** Multi-tenant RBAC, domain verification, B2B billing, two-way ATS webhooks, and EEOC/GDPR compliance double backend complexity.

* **B2C Trust & Candor Risk:** Any perceived exposure of private `User Graph` weights or `EXCLUDES` edges to employers would undermine candidate trust.

* **Data Quality & Spam:** Open JD publishing attracts agency spam and duplicate postings.

### Documented Future Optionality (Out of Scope — Post-MVP2 Only)

If the platform achieves strong B2C traction post-MVP2 (e.g., 10k+ active candidates or organic hiring-manager inbound), it can optionally extend into a B2B Employer Portal—strictly gated by a privacy firewall where candidate `User Graph` private weights and `EXCLUDES` edges never leave the B2C boundary (opt-in sharing only):

* **Skill-Graph JD Optimizer & Calibration**

* **Blind Verified-Claim Shortlist (`Faithfulness == 1.0`)**

* **Automated Interview Rubric & Gap-Probe Generator**

* **Two-Way ATS Sync**