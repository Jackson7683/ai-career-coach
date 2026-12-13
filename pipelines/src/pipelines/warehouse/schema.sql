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
