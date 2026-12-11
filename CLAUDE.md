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
2. Legal ingestion only: use public ATS APIs (Greenhouse, Lever, Ashby) or user-uploaded JDs—never scrape LinkedIn.
3. Zero-hallucination guardrails: enforce Neo4j `EXCLUDES` edges and wrap all external JD text in `<untrusted_job_description>` tags.
4. Never commit `.env.local` or secret keys.

## Conventions

_TBD (branch naming, code style, testing, commit messages)._

## Ownership

_TBD (which agent/person owns which area)._
