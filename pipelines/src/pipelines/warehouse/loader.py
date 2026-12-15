"""Load staged postings into the star schema.

`load_postings` enriches each `StagedPosting` (work mode, seniority, industry,
skills), stages rows in temp tables and MERGEs them into `dim_companies`,
`dim_skills`, `fact_job_postings` and `bridge_job_skills`. Loading the same
file twice gives the same tables. `refresh_seen_metadata` then copies
`last_seen_at` / `frequency_index` from the dedup table onto the fact, so
repeat fetches show up in the warehouse without new rows.

Nothing here commits; the caller owns the transaction.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from pipelines.lake import StagedPosting
from pipelines.transform.enrich import (
    INDUSTRY_SECTORS, Seniority, WorkMode, enrich_posting,
)
from pipelines.warehouse.db import (
    company_key, create_staging, insert_rows, merge_sql, normalize_company, skill_key, utc_naive,
)

TAXONOMY_SOURCE = "seed_v1"
ATS_PROVIDERS = {"greenhouse", "lever", "ashby", "usajobs"}  # board-based sources (USAJobs: agency code)

COMPANY_COLS = ("company_key", "company_name", "normalized_name", "industry_sector", "industry_sector_source",
                "ats_provider", "board_token", "is_active", "consecutive_failures", "first_seen_at",
                "last_seen_at", "updated_at")
SKILL_COLS = ("skill_key", "skill_name", "skill_category", "industry_sector", "taxonomy_source",
              "first_seen_at", "updated_at")
FACT_COLS = ("posting_key", "company_key", "source", "source_job_id", "board_token", "title", "location",
             "country", "work_mode", "seniority_level", "industry_sector", "employment_type", "department",
             "team", "salary_currency", "salary_min", "salary_max", "salary_interval", "job_url", "skill_count",
             "injection_flagged", "pii_masked_count", "raw_s3_key", "posting_s3_key", "published_at",
             "first_seen_at", "last_seen_at", "first_seen_date", "frequency_index", "loaded_at")
BRIDGE_COLS = ("posting_key", "skill_key", "is_required", "mention_count", "loaded_at")


@dataclass(frozen=True)
class LoadStats:
    postings: int
    companies: int
    skills: int
    bridge_rows: int


def _clip(value: str | None, n: int) -> str | None:
    return value[:n] if value else value


def registry_sectors(conn: Any, keys: Sequence[str]) -> dict[str, str]:
    """Industry sectors set by the company registry (P1-7); they override inferred ones."""
    if not keys:
        return {}
    with conn.cursor() as cur:
        placeholders = ", ".join(["%s"] * len(keys))
        cur.execute(
            "SELECT company_key, industry_sector FROM warehouse.dim_companies "
            f"WHERE industry_sector_source = 'registry' AND industry_sector IS NOT NULL "
            f"AND company_key IN ({placeholders})",
            list(keys),
        )
        return {k: s for k, s in cur.fetchall()}


def registry_boards(conn: Any, boards: set[tuple[str, str]]) -> dict[tuple[str, str], tuple[str, str, str | None]]:
    """(provider, lower(board)) -> (company_key, company_name, sector) for boards in `ops.company_boards`."""
    from pipelines.registry.store import registry_companies

    return registry_companies(conn, boards)


def load_postings(conn: Any, staged: Sequence[StagedPosting], posting_s3_key: str,
                  *, loaded_at: datetime | None = None) -> LoadStats:
    loaded = utc_naive(loaded_at or datetime.now(UTC))
    by_fp: dict[str, StagedPosting] = {}
    for rec in staged:  # last one wins if a file repeats a fingerprint
        by_fp[rec.fingerprint] = rec
    if not by_fp:
        return LoadStats(0, 0, 0, 0)

    # Postings from a registered board belong to the registry's company (P1-7):
    # Lever and Ashby only give the board token ("palantir"), not the name.
    registered = registry_boards(conn, {
        (r.posting.source.value, r.posting.board) for r in by_fp.values()
        if r.posting.source.value in ATS_PROVIDERS and r.posting.board
    })

    def company_name(rec: StagedPosting) -> str:
        hit = registered.get((rec.posting.source.value, (rec.posting.board or "").lower()))
        if hit:
            return hit[1]
        return (rec.posting.company or rec.posting.board or "unknown").strip()

    overrides = registry_sectors(conn, sorted({company_key(company_name(r)) for r in by_fp.values()}))
    overrides.update({ckey: sector for ckey, _, sector in registered.values() if sector})

    companies: dict[str, list[Any]] = {}
    skills: dict[str, tuple[Any, ...]] = {}
    facts: list[tuple[Any, ...]] = []
    bridge: list[tuple[Any, ...]] = []
    for fp, rec in by_fp.items():
        p = rec.posting
        name = company_name(rec)
        ckey = company_key(name)
        e = enrich_posting(p, overrides.get(ckey))
        if e.industry_sector not in INDUSTRY_SECTORS and ckey not in overrides:
            raise ValueError(f"Unknown industry sector {e.industry_sector!r} for posting {fp}")
        first = utc_naive(rec.first_seen_at)
        provider = p.source.value if p.source.value in ATS_PROVIDERS else None

        row = companies.get(ckey)
        if row is None:
            companies[ckey] = [
                ckey, _clip(name, 256), _clip(normalize_company(name), 256), e.industry_sector,
                "registry" if ckey in overrides else "inferred", provider, _clip(p.board, 128) if provider else None,
                True, 0, first, first, loaded,
            ]
        else:
            row[9] = min(row[9], first)
            row[10] = max(row[10], first)

        for s in e.skills:
            skey = skill_key(s.name)
            skills.setdefault(skey, (skey, s.name, s.category, s.industry_sector, TAXONOMY_SOURCE, loaded, loaded))
            bridge.append((fp, skey, s.is_required, s.mention_count, loaded))

        comp = p.compensation
        facts.append((
            fp, ckey, p.source.value, _clip(p.source_job_id, 256), _clip(p.board, 128), _clip(p.title, 512),
            _clip(p.location, 512), _clip(p.country, 128), e.work_mode.value, e.seniority_level.value,
            e.industry_sector, _clip(p.employment_type, 64), _clip(p.department, 256), _clip(p.team, 256),
            _clip(comp.currency, 16) if comp else None, comp.min_amount if comp else None,
            comp.max_amount if comp else None, _clip(comp.interval, 32) if comp else None,
            _clip(str(p.job_url) if p.job_url else None, 2048), len(e.skills), rec.injection_flagged,
            rec.pii_masked_count, rec.raw_s3_key, posting_s3_key, utc_naive(p.published_at),
            first, first, first.date(), 1, loaded,
        ))

    with conn.cursor() as cur:
        create_staging(cur, "stg_dim_companies", "warehouse.dim_companies")
        insert_rows(cur, "stg_dim_companies", COMPANY_COLS, companies.values())
        cur.execute(merge_sql(
            "warehouse.dim_companies", "stg_dim_companies", ["company_key"], COMPANY_COLS,
            update={
                # The registry (P1-7) owns sector, board and health columns once it has a row.
                "industry_sector": "CASE WHEN t.industry_sector_source = 'registry' THEN t.industry_sector "
                                   "ELSE s.industry_sector END",
                "industry_sector_source": "CASE WHEN t.industry_sector_source = 'registry' THEN 'registry' "
                                          "ELSE s.industry_sector_source END",
                "ats_provider": "COALESCE(t.ats_provider, s.ats_provider)",
                "board_token": "COALESCE(t.board_token, s.board_token)",
                "is_active": "t.is_active",
                "consecutive_failures": "t.consecutive_failures",
                "first_seen_at": "LEAST(t.first_seen_at, s.first_seen_at)",
                "last_seen_at": "GREATEST(t.last_seen_at, s.last_seen_at)",
            },
        ))

        create_staging(cur, "stg_dim_skills", "warehouse.dim_skills")
        insert_rows(cur, "stg_dim_skills", SKILL_COLS, skills.values())
        cur.execute(merge_sql(
            "warehouse.dim_skills", "stg_dim_skills", ["skill_key"], SKILL_COLS,
            update={"first_seen_at": "LEAST(t.first_seen_at, s.first_seen_at)"},
        ))

        create_staging(cur, "stg_fact_job_postings", "warehouse.fact_job_postings")
        insert_rows(cur, "stg_fact_job_postings", FACT_COLS, facts)
        cur.execute(merge_sql(
            "warehouse.fact_job_postings", "stg_fact_job_postings", ["posting_key"], FACT_COLS,
            update={
                "first_seen_at": "LEAST(t.first_seen_at, s.first_seen_at)",
                "first_seen_date": "LEAST(t.first_seen_date, s.first_seen_date)",
                "last_seen_at": "GREATEST(t.last_seen_at, s.last_seen_at)",
                "frequency_index": "t.frequency_index",
            },
        ))

        # Re-derive the posting's skills: drop its old bridge rows, insert the new set.
        create_staging(cur, "stg_bridge_job_skills", "warehouse.bridge_job_skills")
        insert_rows(cur, "stg_bridge_job_skills", BRIDGE_COLS, bridge)
        cur.execute(
            "DELETE FROM warehouse.bridge_job_skills USING stg_fact_job_postings s "
            "WHERE warehouse.bridge_job_skills.posting_key = s.posting_key"
        )
        cur.execute(
            f"INSERT INTO warehouse.bridge_job_skills ({', '.join(BRIDGE_COLS)}) "
            f"SELECT {', '.join(BRIDGE_COLS)} FROM stg_bridge_job_skills"
        )
    return LoadStats(len(facts), len(companies), len(skills), len(bridge))


def refresh_seen_metadata(conn: Any) -> int:
    """Copy dedup counters onto the fact and companies. Returns fact rows changed."""
    with conn.cursor() as cur:
        cur.execute(
            "UPDATE warehouse.fact_job_postings "
            "SET last_seen_at = o.last_seen_at, frequency_index = o.frequency_index "
            "FROM ops.posting_fingerprints o "
            "WHERE warehouse.fact_job_postings.posting_key = o.fingerprint "
            "AND (warehouse.fact_job_postings.last_seen_at <> o.last_seen_at "
            "OR warehouse.fact_job_postings.frequency_index <> o.frequency_index)"
        )
        changed = cur.rowcount
        cur.execute(
            "UPDATE warehouse.dim_companies SET last_seen_at = f.last_seen_at "
            "FROM (SELECT company_key, MAX(last_seen_at) AS last_seen_at "
            "      FROM warehouse.fact_job_postings GROUP BY company_key) f "
            "WHERE warehouse.dim_companies.company_key = f.company_key "
            "AND f.last_seen_at > warehouse.dim_companies.last_seen_at"
        )
    return changed


@dataclass(frozen=True)
class SliceCheck:
    fact_rows: int
    missing_slices: int
    bad_work_mode: int
    bad_seniority: int
    orphan_bridge_rows: int

    @property
    def ok(self) -> bool:
        return self.missing_slices == self.bad_work_mode == self.bad_seniority == self.orphan_bridge_rows == 0


def check_warehouse(conn: Any) -> SliceCheck:
    """Data-quality checks standing in for CHECK constraints (which Redshift lacks)."""
    modes = ", ".join(f"'{m.value}'" for m in WorkMode)
    levels = ", ".join(f"'{s.value}'" for s in Seniority)
    with conn.cursor() as cur:
        cur.execute(
            "SELECT COUNT(*), "
            "SUM(CASE WHEN work_mode IS NULL OR seniority_level IS NULL OR industry_sector IS NULL "
            "    THEN 1 ELSE 0 END), "
            f"SUM(CASE WHEN work_mode NOT IN ({modes}) THEN 1 ELSE 0 END), "
            f"SUM(CASE WHEN seniority_level NOT IN ({levels}) THEN 1 ELSE 0 END) "
            "FROM warehouse.fact_job_postings"
        )
        total, missing, bad_mode, bad_level = cur.fetchone()
        cur.execute(
            "SELECT COUNT(*) FROM warehouse.bridge_job_skills b "
            "LEFT JOIN warehouse.fact_job_postings f ON f.posting_key = b.posting_key "
            "LEFT JOIN warehouse.dim_skills s ON s.skill_key = b.skill_key "
            "WHERE f.posting_key IS NULL OR s.skill_key IS NULL"
        )
        orphans = cur.fetchone()[0]
    return SliceCheck(total, missing or 0, bad_mode or 0, bad_level or 0, orphans)
