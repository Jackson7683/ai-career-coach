-- Warehouse star schema (P1-4). Runs on local Postgres and on Amazon Redshift.
--
-- Redshift-compatible on purpose:
--   * no SERIAL / IDENTITY: keys are SHA-256 hex strings computed in Python, so
--     loads are idempotent and the same key comes out on every engine;
--   * no JSONB, arrays, CHECK constraints, ON CONFLICT or TEXT (Redshift TEXT is
--     VARCHAR(256)); allowed values are enforced by the loader instead;
--   * PRIMARY KEY is informational on Redshift; loads go through staging tables
--     and MERGE, which both engines support (Postgres 15+).
-- Timestamps are TIMESTAMP holding UTC.
-- On Redshift, add DISTKEY(posting_key) / SORTKEY(first_seen_date) to the fact
-- and bridge tables in the Terraform-managed DDL.

CREATE SCHEMA IF NOT EXISTS warehouse;
CREATE SCHEMA IF NOT EXISTS ops;

CREATE TABLE IF NOT EXISTS warehouse.dim_companies (
    company_key            VARCHAR(64)   NOT NULL,  -- sha256(normalized company name)
    company_name           VARCHAR(256)  NOT NULL,
    normalized_name        VARCHAR(256)  NOT NULL,
    industry_sector        VARCHAR(64),
    industry_sector_source VARCHAR(16),             -- 'inferred' (keyword rules) | 'registry' (P1-7, wins)
    ats_provider           VARCHAR(32),             -- greenhouse | lever | ashby | NULL for manual JDs
    board_token            VARCHAR(128),
    is_active              BOOLEAN       NOT NULL DEFAULT TRUE,
    consecutive_failures   INTEGER       NOT NULL DEFAULT 0,
    first_seen_at          TIMESTAMP     NOT NULL,
    last_seen_at           TIMESTAMP     NOT NULL,
    updated_at             TIMESTAMP     NOT NULL,
    PRIMARY KEY (company_key)
);

CREATE TABLE IF NOT EXISTS warehouse.dim_skills (
    skill_key              VARCHAR(64)   NOT NULL,  -- sha256(lower(skill_name))
    skill_name             VARCHAR(128)  NOT NULL,
    skill_category         VARCHAR(64)   NOT NULL,
    industry_sector        VARCHAR(64)   NOT NULL,  -- 'cross_industry' for general skills
    taxonomy_source        VARCHAR(32)   NOT NULL,  -- 'seed_v1' until the Neo4j skill graph (P2-2)
    first_seen_at          TIMESTAMP     NOT NULL,
    updated_at             TIMESTAMP     NOT NULL,
    PRIMARY KEY (skill_key)
);

CREATE TABLE IF NOT EXISTS warehouse.fact_job_postings (
    posting_key            VARCHAR(64)   NOT NULL,  -- dedup fingerprint (P1-3)
    company_key            VARCHAR(64)   NOT NULL,
    source                 VARCHAR(32)   NOT NULL,
    source_job_id          VARCHAR(256)  NOT NULL,
    board_token            VARCHAR(128),
    title                  VARCHAR(512)  NOT NULL,
    location               VARCHAR(512),
    country                VARCHAR(128),
    -- MetricFlow slice columns (P2-5)
    work_mode              VARCHAR(16)   NOT NULL,  -- remote | hybrid | onsite
    seniority_level        VARCHAR(16)   NOT NULL,  -- intern | entry | mid | senior | lead | manager | director | executive
    industry_sector        VARCHAR(64)   NOT NULL,
    employment_type        VARCHAR(64),
    department             VARCHAR(256),
    team                   VARCHAR(256),
    salary_currency        VARCHAR(16),
    salary_min             DECIMAL(14,2),
    salary_max             DECIMAL(14,2),
    salary_interval        VARCHAR(32),
    job_url                VARCHAR(2048),
    skill_count            INTEGER       NOT NULL,
    injection_flagged      BOOLEAN       NOT NULL,  -- the scrubber removed something
    pii_masked_count       INTEGER       NOT NULL,
    raw_s3_key             VARCHAR(1024),           -- immutable API response this came from
    posting_s3_key         VARCHAR(1024) NOT NULL,  -- guarded posting JSONL (full description text)
    published_at           TIMESTAMP,
    first_seen_at          TIMESTAMP     NOT NULL,
    last_seen_at           TIMESTAMP     NOT NULL,
    first_seen_date        DATE          NOT NULL,
    frequency_index        INTEGER       NOT NULL,  -- times the fingerprint was fetched
    loaded_at              TIMESTAMP     NOT NULL,
    PRIMARY KEY (posting_key)
);

CREATE TABLE IF NOT EXISTS warehouse.bridge_job_skills (
    posting_key            VARCHAR(64)   NOT NULL,
    skill_key              VARCHAR(64)   NOT NULL,
    is_required            BOOLEAN       NOT NULL,  -- false when only listed under "nice to have"
    mention_count          INTEGER       NOT NULL,
    loaded_at              TIMESTAMP     NOT NULL,
    PRIMARY KEY (posting_key, skill_key)
);

-- Match runs (P2-5 semantic layer; written by pipelines.warehouse.match_runs from
-- the P2-4 ats_scorer reports). One row per scoring of one posting for one
-- candidate. Scores are the deterministic Skill-Graph and ATS scores, 0..1,
-- checked by the writer.
-- `candidate_id` is the opaque Neo4j :Candidate id: no names or resume text here.
CREATE TABLE IF NOT EXISTS warehouse.fact_match_runs (
    match_run_key          VARCHAR(64)   NOT NULL,  -- sha256(candidate_id, posting_key, run_at)
    candidate_id           VARCHAR(64)   NOT NULL,
    career_goal_id         VARCHAR(64),             -- :CareerGoal the run scored against, if any
    posting_key            VARCHAR(64)   NOT NULL,  -- warehouse.fact_job_postings
    job_track              VARCHAR(128),            -- :CareerTrack name the posting maps to; NULL = unmapped
    match_score            DECIMAL(6,4)  NOT NULL,  -- 0..1 Skill-Graph match score (keyword coverage without a graph)
    ats_score              DECIMAL(6,4),            -- 0..1 ATS score (the 0-100 score / 100)
    required_skill_count   INTEGER       NOT NULL,
    missing_skill_count    INTEGER       NOT NULL,
    scorer_version         VARCHAR(32)   NOT NULL,
    run_at                 TIMESTAMP     NOT NULL,
    run_date               DATE          NOT NULL,
    loaded_at              TIMESTAMP     NOT NULL,
    PRIMARY KEY (match_run_key)
);

-- Per-skill outcome of a match run: which of the posting's skills the candidate
-- covers. Feeds `top_missing_skills_30d`.
CREATE TABLE IF NOT EXISTS warehouse.bridge_match_run_skills (
    match_run_key          VARCHAR(64)   NOT NULL,
    skill_key              VARCHAR(64)   NOT NULL,  -- warehouse.dim_skills
    skill_name             VARCHAR(128)  NOT NULL,  -- as scored, so gaps outside dim_skills still have a name
    is_required            BOOLEAN       NOT NULL,
    coverage               VARCHAR(16)   NOT NULL,  -- covered | transferable | missing | excluded
    run_date               DATE          NOT NULL,
    loaded_at              TIMESTAMP     NOT NULL,
    PRIMARY KEY (match_run_key, skill_key)
);

-- Dedup state used by the ingestion DAG (PostgresDedupStore). One row per
-- fingerprint; repeat fetches only move last_seen_at and frequency_index.
CREATE TABLE IF NOT EXISTS ops.posting_fingerprints (
    fingerprint            VARCHAR(64)   NOT NULL,
    source                 VARCHAR(32)   NOT NULL,
    source_job_id          VARCHAR(256)  NOT NULL,
    board_token            VARCHAR(128),
    first_seen_at          TIMESTAMP     NOT NULL,
    last_seen_at           TIMESTAMP     NOT NULL,
    frequency_index        INTEGER       NOT NULL,
    posting_s3_key         VARCHAR(1024),
    PRIMARY KEY (fingerprint)
);

-- Company & ATS board registry (P1-7, pipelines.registry). One row per board;
-- a company can have several (say Greenhouse and Lever). The discovery DAG adds
-- boards, `ats_ingestion` records each fetch here, and a board is paused
-- (is_active = FALSE) after `PAUSE_AFTER_404S` consecutive 404s. Timeouts and
-- 5xx answers don't count. `warehouse.dim_companies` mirrors each company's
-- primary board (the active one with the most jobs).
CREATE TABLE IF NOT EXISTS ops.company_boards (
    board_id               VARCHAR(64)   NOT NULL,  -- sha256(provider, lower(board_token))
    company_key            VARCHAR(64)   NOT NULL,  -- same key as warehouse.dim_companies
    company_name           VARCHAR(256)  NOT NULL,
    ats_provider           VARCHAR(32)   NOT NULL,  -- greenhouse | lever | ashby | usajobs
    board_token            VARCHAR(128)  NOT NULL,  -- USAJobs: lower-case agency subelement code
    industry_sector        VARCHAR(64),             -- from the source directory; NULL = infer from postings
    website                VARCHAR(512),
    discovery_source       VARCHAR(32)   NOT NULL,  -- seed | yc | sp500 | usajobs | user_url
    is_active              BOOLEAN       NOT NULL,
    consecutive_failures   INTEGER       NOT NULL,  -- consecutive 404s
    last_status            VARCHAR(16),             -- ok | not_found | error
    last_error             VARCHAR(512),
    last_job_count         INTEGER,
    discovered_at          TIMESTAMP     NOT NULL,
    last_checked_at        TIMESTAMP,
    last_success_at        TIMESTAMP,
    updated_at             TIMESTAMP     NOT NULL,
    PRIMARY KEY (board_id)
);

-- Companies from public directories, and what probing the ATS APIs found.
-- Misses are re-probed after a few weeks, errors on the next run.
CREATE TABLE IF NOT EXISTS ops.discovery_candidates (
    candidate_key          VARCHAR(64)   NOT NULL,  -- sha256(source, normalized company name)
    source                 VARCHAR(32)   NOT NULL,
    company_name           VARCHAR(256)  NOT NULL,
    website                VARCHAR(512),
    industry_sector        VARCHAR(64),
    status                 VARCHAR(16)   NOT NULL,  -- found | not_found | error
    board_id               VARCHAR(64),
    probe_count            INTEGER       NOT NULL,
    first_seen_at          TIMESTAMP     NOT NULL,
    last_probed_at         TIMESTAMP     NOT NULL,
    PRIMARY KEY (candidate_key)
);

-- Job URLs users pasted; the discovery DAG checks each board and adds it.
CREATE TABLE IF NOT EXISTS ops.board_submissions (
    submission_id          VARCHAR(64)   NOT NULL,  -- sha256(provider, lower(board_token))
    url                    VARCHAR(2048) NOT NULL,
    ats_provider           VARCHAR(32)   NOT NULL,
    board_token            VARCHAR(128)  NOT NULL,
    company_name           VARCHAR(256),
    status                 VARCHAR(16)   NOT NULL,  -- pending | accepted | rejected
    note                   VARCHAR(512),
    submitted_at           TIMESTAMP     NOT NULL,
    processed_at           TIMESTAMP,
    PRIMARY KEY (submission_id)
);
