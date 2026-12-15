"""Map directory industry labels onto `pipelines.transform.enrich.INDUSTRY_SECTORS`.

A sector from the registry wins over the keyword rules in `enrich`, so only map
labels that clearly name one sector; anything unclear returns None and the
postings decide.
"""

from __future__ import annotations

from pipelines.transform.enrich import INDUSTRY_SECTORS

# YC (yc-oss/api) `subindustry` is "Industry -> Sub", or just "Industry".
_YC_SUB: dict[str, str] = {
    "B2B -> Supply Chain and Logistics": "logistics",
    "B2B -> Finance and Accounting": "finance",
    "B2B -> Retail": "retail",
    "B2B -> Legal": "professional_services",
    "B2B -> Recruiting and Talent": "professional_services",
    "Industrials -> Energy": "energy",
    "Industrials -> Climate": "energy",
    "Industrials -> Defense": "government",
    "Consumer -> Gaming": "media",
    "Consumer -> Content": "media",
    "Consumer -> Social": "media",
    "Consumer -> Travel, Leisure and Tourism": "hospitality",
    "Consumer -> Food and Beverage": "hospitality",
    "Consumer -> Transportation Services": "logistics",
    "Healthcare -> Healthcare IT": "healthcare",
}
_YC_INDUSTRY: dict[str, str] = {
    "B2B": "technology",
    "Fintech": "finance",
    "Healthcare": "healthcare",
    "Industrials": "manufacturing",
    "Consumer": "retail",
    "Education": "education",
    "Government": "government",
}

# S&P 500 GICS sector, refined by sub-industry where the sector is broad.
_GICS_SUB_KEYWORDS: list[tuple[str, str]] = [
    ("Air Freight", "logistics"),
    ("Logistics", "logistics"),
    ("Rail Transportation", "logistics"),
    ("Cargo Ground Transportation", "logistics"),
    ("Passenger Airlines", "hospitality"),
    ("Hotels", "hospitality"),
    ("Restaurants", "hospitality"),
    ("Casinos", "hospitality"),
    ("Aerospace & Defense", "manufacturing"),
    ("Education Services", "education"),
    ("Interactive Home Entertainment", "media"),
    ("Movies & Entertainment", "media"),
    ("Broadcasting", "media"),
    ("Publishing", "media"),
    ("Advertising", "media"),
    ("Research & Consulting", "professional_services"),
    ("Human Resource & Employment", "professional_services"),
]
_GICS_SECTOR: dict[str, str] = {
    "Information Technology": "technology",
    "Communication Services": "media",
    "Financials": "finance",
    "Health Care": "healthcare",
    "Consumer Discretionary": "retail",
    "Consumer Staples": "retail",
    "Industrials": "manufacturing",
    "Materials": "manufacturing",
    "Energy": "energy",
    "Utilities": "energy",
    # Real Estate has no sector of its own: left to the postings.
}


def yc_sector(industry: str | None, subindustry: str | None) -> str | None:
    sub = (subindustry or "").strip()
    if sub in _YC_SUB:
        return _YC_SUB[sub]
    return _YC_INDUSTRY.get((industry or "").strip())


def gics_sector(sector: str | None, sub_industry: str | None) -> str | None:
    sub = sub_industry or ""
    for keyword, mapped in _GICS_SUB_KEYWORDS:
        if keyword in sub:
            return mapped
    return _GICS_SECTOR.get((sector or "").strip())


def check_sector(sector: str | None) -> str | None:
    if sector is not None and sector not in INDUSTRY_SECTORS:
        raise ValueError(f"Unknown industry sector {sector!r}; expected one of {INDUSTRY_SECTORS}")
    return sector
