"""Where discovery candidates come from.

- `seed_candidates`: the committed `data/seed_boards.json`, boards checked by
  hand across tech and non-tech sectors (healthcare, finance, education,
  logistics, media, ...). Still probed before they go active.
- `yc_candidates`: the yc-oss/api directory of Y Combinator companies
  (active and hiring only). It has names, websites and industries but no ATS
  boards, so their boards are guessed and probed.
- `sp500_candidates`: the S&P 500 list from the `datasets/s-and-p-500-companies`
  data package (derived from Wikipedia, CC BY-SA 4.0: credit Wikipedia's "List of
  S&P 500 companies"). Most of these hire through Workday / iCIMS, so few have
  Greenhouse / Lever / Ashby boards until those connectors exist (MVP2).

- `usajobs_candidates`: federal agencies from the USAJobs code list (public, no
  key); each agency code is a "board" whose postings come from the USAJobs
  Search API (needs `USAJOBS_API_KEY` + `USAJOBS_EMAIL`).

User-pasted URLs come in through `pipelines.registry.store.submit_board_url`.
Adzuna is not a source: its API terms don't allow it without a licence.
Downloads use the standard library so the stock Airflow image needs nothing extra.
"""

from __future__ import annotations

import csv
import io
import json
import urllib.request
from importlib import resources
from typing import Any

from pipelines.registry.models import BoardRef, CompanyCandidate
from pipelines.registry.sectors import check_sector, gics_sector, yc_sector

YC_URL = "https://raw.githubusercontent.com/yc-oss/api/main/companies/all.json"
SP500_URL = "https://raw.githubusercontent.com/datasets/s-and-p-500-companies/main/data/constituents.csv"
USAJOBS_CODES_URL = "https://data.usajobs.gov/api/codelist/agencysubelements"
USER_AGENT = "ai-career-coach-registry/0.1 (+public company directories)"
SOURCES = ("seed", "yc", "sp500", "usajobs")


def download(url: str, timeout: float = 60.0) -> bytes:
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310 (fixed https URLs)
        return resp.read()


def seed_candidates(data: list[dict[str, Any]] | None = None) -> list[CompanyCandidate]:
    if data is None:
        text = resources.files("pipelines.registry").joinpath("data/seed_boards.json").read_text("utf-8")
        data = json.loads(text)["companies"]
    return [
        CompanyCandidate(
            source="seed",
            company_name=row["company_name"],
            website=row.get("website"),
            industry_sector=check_sector(row.get("industry_sector")),
            boards=[BoardRef(row["ats_provider"], row["board_token"].lower())],
        )
        for row in data
    ]


def yc_candidates(data: list[dict[str, Any]]) -> list[CompanyCandidate]:
    """Active, hiring YC companies. Others rarely have a live board."""
    out = []
    for c in data:
        if c.get("status") != "Active" or not c.get("isHiring") or not c.get("name"):
            continue
        out.append(CompanyCandidate(
            source="yc",
            company_name=c["name"].strip(),
            website=c.get("website") or None,
            industry_sector=check_sector(yc_sector(c.get("industry"), c.get("subindustry"))),
            slug_hints=[c["slug"]] if c.get("slug") else [],
        ))
    return out


def sp500_candidates(csv_text: str) -> list[CompanyCandidate]:
    out = []
    for row in csv.DictReader(io.StringIO(csv_text)):
        name = (row.get("Security") or "").strip()
        if not name:
            continue
        out.append(CompanyCandidate(
            source="sp500",
            company_name=name,
            industry_sector=check_sector(gics_sector(row.get("GICS Sector"), row.get("GICS Sub-Industry"))),
        ))
    return out


def usajobs_candidates(codelist: dict[str, Any]) -> list[CompanyCandidate]:
    """Enabled agency subelements that no other entry names as its parent (the leaves).

    Parents ("VA", "AF") would repeat their children's postings.
    """
    values = [v for v in ((codelist.get("CodeList") or [{}])[0]).get("ValidValue") or []
              if v.get("Code") and v.get("IsDisabled") != "Yes"]
    parents = {v.get("ParentCode") for v in values if v.get("ParentCode")}
    return [
        CompanyCandidate(
            source="usajobs",
            company_name=v["Value"].strip(),
            website="https://www.usajobs.gov",
            industry_sector="government",
            boards=[BoardRef("usajobs", v["Code"].strip().lower())],
        )
        for v in values if v["Code"] not in parents and (v.get("Value") or "").strip()
    ]


def fetch_candidates(source: str) -> list[CompanyCandidate]:
    if source == "seed":
        return seed_candidates()
    if source == "yc":
        return yc_candidates(json.loads(download(YC_URL)))
    if source == "sp500":
        return sp500_candidates(download(SP500_URL).decode("utf-8"))
    if source == "usajobs":
        return usajobs_candidates(json.loads(download(USAJOBS_CODES_URL)))
    raise ValueError(f"Unknown source {source!r}; expected one of {SOURCES}")


def sample_candidates(source: str) -> list[CompanyCandidate]:
    """Offline stand-ins (fictional companies in the real formats) for `use_samples` runs and tests."""
    data = resources.files("pipelines.registry").joinpath("data")
    if source == "seed":
        return seed_candidates()
    if source == "yc":
        return yc_candidates(json.loads(data.joinpath("sample_yc.json").read_text("utf-8")))
    if source == "sp500":
        return sp500_candidates(data.joinpath("sample_sp500.csv").read_text("utf-8"))
    if source == "usajobs":
        return usajobs_candidates(json.loads(data.joinpath("sample_usajobs_codes.json").read_text("utf-8")))
    raise ValueError(f"Unknown source {source!r}; expected one of {SOURCES}")
