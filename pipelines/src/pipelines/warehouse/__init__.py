"""Warehouse star schema (Postgres locally, Redshift-compatible) and its loaders."""

from pipelines.warehouse.db import apply_schema, company_key, schema_sql, skill_key
from pipelines.warehouse.dedup_store import PostgresDedupStore
from pipelines.warehouse.loader import (
    LoadStats,
    SliceCheck,
    check_warehouse,
    load_postings,
    refresh_seen_metadata,
)
from pipelines.warehouse.match_runs import MatchRun, MatchSkill, record_match_runs

__all__ = [
    "LoadStats",
    "MatchRun",
    "MatchSkill",
    "PostgresDedupStore",
    "SliceCheck",
    "apply_schema",
    "check_warehouse",
    "company_key",
    "load_postings",
    "record_match_runs",
    "refresh_seen_metadata",
    "schema_sql",
    "skill_key",
]
