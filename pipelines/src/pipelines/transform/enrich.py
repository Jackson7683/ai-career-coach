"""Derive warehouse slice columns from a sanitized `JobPosting`.

Everything here is deterministic (regex and keyword rules, no LLM), so the same
posting always gets the same slices:

- `work_mode`: `remote` / `hybrid` / `onsite`
- `seniority_level`: `intern` / `entry` / `mid` / `senior` / `lead` / `manager` / `director` / `executive`
- `industry_sector`: one of `INDUSTRY_SECTORS`
- skills: matches against the seed taxonomy in `data/skills_seed.json`

The seed taxonomy is a stand-in until the Neo4j skill graph (P2-2) exists; the
company registry (P1-7) overrides the inferred industry via `sector_override`.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from enum import StrEnum
from functools import cache
from importlib import resources

from pipelines.transform.models import JobPosting, WorkplaceType


class WorkMode(StrEnum):
    REMOTE = "remote"
    HYBRID = "hybrid"
    ONSITE = "onsite"


class Seniority(StrEnum):
    INTERN = "intern"
    ENTRY = "entry"
    MID = "mid"
    SENIOR = "senior"
    LEAD = "lead"  # staff / principal / lead IC
    MANAGER = "manager"
    DIRECTOR = "director"
    EXECUTIVE = "executive"


# --- work mode -----------------------------------------------------------------

_HYBRID_RE = re.compile(r"\bhybrid\b", re.I)
_REMOTE_RE = re.compile(r"\b(?:remote|work from home|wfh|distributed team|anywhere)\b", re.I)
_NOT_REMOTE_RE = re.compile(
    r"\b(?:not|no|non)[- ](?:an? )?(?:fully )?remote\b|\bremote work is not\b|\bnot eligible for remote\b", re.I
)
_ONSITE_RE = re.compile(r"\b(?:on[- ]?site|in[- ]office|in the office|in[- ]person)\b", re.I)


def infer_work_mode(posting: JobPosting) -> WorkMode:
    """Use the ATS field when it is set; otherwise read location, title, then description.

    A posting that never mentions remote or hybrid work is `onsite`: boards only
    call out flexibility when it exists.
    """
    if posting.workplace_type != WorkplaceType.UNKNOWN:
        return WorkMode(posting.workplace_type.value)
    head = " ".join(filter(None, [posting.title, posting.location, *posting.all_locations]))
    for text in (head, posting.description_text):
        if _HYBRID_RE.search(text):
            return WorkMode.HYBRID
        if _REMOTE_RE.search(text) and not _NOT_REMOTE_RE.search(text):
            return WorkMode.REMOTE
        if _ONSITE_RE.search(text):
            return WorkMode.ONSITE
    return WorkMode.ONSITE


# --- seniority -----------------------------------------------------------------

def _w(pattern: str) -> re.Pattern[str]:
    return re.compile(rf"(?<![A-Za-z]){pattern}(?![A-Za-z])", re.I)


_TITLE_RULES: list[tuple[Seniority, re.Pattern[str]]] = [
    (Seniority.INTERN, _w(r"(?:intern|internship|co-?op|apprentice(?:ship)?|working student)")),
    (Seniority.EXECUTIVE, _w(r"(?:chief|c[etofimr]o|ciso|vp|svp|evp|vice president|president|founder)")),
    (Seniority.DIRECTOR, _w(r"(?:director|head of)")),
    (Seniority.LEAD, _w(r"(?:senior staff|senior principal|principal|distinguished|fellow)")),
    # "Senior / Staff" ranges resolve to the lower level.
    (Seniority.SENIOR, _w(r"(?:senior|sr\.?|snr|iii|iv)")),
    (Seniority.LEAD, _w(r"(?:staff|lead|tech lead|team lead)")),
    (Seniority.ENTRY, _w(r"(?:junior|jr\.?|entry[- ]level|graduate|new grad|associate|trainee|i)")),
    (Seniority.MID, _w(r"(?:mid[- ]level|intermediate|ii)")),
]
_MANAGER_RE = _w(r"(?:manager|managing)")
# "Manager" in these titles is usually an individual-contributor role.
_IC_MANAGER_RE = _w(
    r"(?:product|project|program|account|relationship|case|community|content|marketing|"
    r"customer success|success|partner|territory|channel|category|brand|social media)"
)
_YEARS_RE = re.compile(
    r"(\d{1,2})\s*\+?\s*(?:-|–|to)?\s*(?:\d{1,2}\s*)?\+?\s*years?(?:\s+of)?(?:\s+\w+){0,4}?\s+experience",
    re.I,
)


def infer_seniority(posting: JobPosting) -> Seniority:
    """Title keywords first; then the smallest "N+ years of experience" in the description."""
    title = posting.title
    for level, pattern in _TITLE_RULES[:3]:  # intern, executive, director
        if pattern.search(title):
            return level
    if _MANAGER_RE.search(title) and not _IC_MANAGER_RE.search(title):
        return Seniority.MANAGER
    for level, pattern in _TITLE_RULES[3:]:
        if pattern.search(title):
            return level
    years = [int(m.group(1)) for m in _YEARS_RE.finditer(posting.description_text)]
    if years:
        y = min(years)
        if y <= 1:
            return Seniority.ENTRY
        if y <= 4:
            return Seniority.MID
        # Years alone never imply staff/lead or management: those need a title.
        return Seniority.SENIOR
    return Seniority.MID


# --- industry ------------------------------------------------------------------

# Keyword weights per sector. Title/department hits count 3x, company name 2x.
_SECTOR_KEYWORDS: dict[str, list[str]] = {
    "technology": [
        "software", "saas", "cloud", "platform", "developer", "engineering", "api", "machine learning",
        "artificial intelligence", "data infrastructure", "devops", "cybersecurity", "open source",
    ],
    "finance": [
        "bank", "banking", "fintech", "payments", "financial services", "investment", "trading", "insurance",
        "asset management", "lending", "credit", "wealth", "brokerage", "accounting", "audit",
    ],
    "healthcare": [
        "hospital", "clinic", "clinical", "patient", "healthcare", "health care", "nurse", "nursing", "medical",
        "pharmacy", "pharmaceutical", "biotech", "therapy", "physician", "dental",
    ],
    "education": [
        "school", "university", "college", "teacher", "teaching", "students", "curriculum", "edtech",
        "education", "tutoring", "academic",
    ],
    "retail": ["retail", "e-commerce", "ecommerce", "store", "merchandising", "consumer goods", "shopper"],
    "manufacturing": [
        "manufacturing", "factory", "plant", "assembly", "industrial", "machinist", "production line",
        "automotive", "aerospace", "semiconductor",
    ],
    "government": ["government", "public sector", "federal", "municipal", "agency", "defense", "civic"],
    "energy": ["energy", "oil and gas", "renewable", "solar", "utility", "utilities", "power grid", "battery"],
    "media": ["media", "publishing", "journalism", "entertainment", "streaming", "gaming", "advertising"],
    "hospitality": ["hospitality", "hotel", "restaurant", "travel agency", "tourism", "food service", "chef"],
    "logistics": ["logistics", "warehouse", "shipping", "freight", "delivery", "fleet", "transportation"],
    "professional_services": ["consulting", "law firm", "legal services", "staffing", "agency services"],
    "nonprofit": ["nonprofit", "non-profit", "charity", "charitable foundation", "ngo", "philanthropy"],
}
INDUSTRY_SECTORS: tuple[str, ...] = (*_SECTOR_KEYWORDS, "other")
_SECTOR_RES = {
    sector: [re.compile(rf"(?<![A-Za-z]){re.escape(k)}(?![A-Za-z])", re.I) for k in kws]
    for sector, kws in _SECTOR_KEYWORDS.items()
}


def infer_industry(posting: JobPosting, sector_override: str | None = None) -> str:
    """Return the registry sector when given, else the best keyword score (ties: first in the list)."""
    if sector_override:
        return sector_override
    weighted = [
        (" ".join(filter(None, [posting.title, posting.department, posting.team])), 3),
        (posting.company or "", 2),
        (posting.description_text, 1),
    ]
    scores = {
        sector: sum(len(rx.findall(text)) * w for text, w in weighted for rx in res)
        for sector, res in _SECTOR_RES.items()
    }
    best = max(scores, key=lambda s: scores[s])
    return best if scores[best] > 0 else "other"


# --- skills --------------------------------------------------------------------

@dataclass(frozen=True)
class SeedSkill:
    name: str
    category: str
    industry_sector: str
    aliases: tuple[str, ...]
    case_sensitive: frozenset[str] = frozenset()


@dataclass(frozen=True)
class SkillMention:
    name: str
    category: str
    industry_sector: str
    mention_count: int
    is_required: bool


@cache
def load_skill_seed() -> tuple[SeedSkill, ...]:
    raw = json.loads(resources.files("pipelines.transform").joinpath("data/skills_seed.json").read_text("utf-8"))
    out = []
    for s in raw["skills"]:
        terms = ([s["name"]] if s.get("match_name", True) else []) + s.get("aliases", [])
        exact = frozenset(t for t in terms if len(t) <= 4) | frozenset(s.get("case_sensitive", []))
        out.append(SeedSkill(s["name"], s["category"], s.get("industry_sector", "cross_industry"),
                             tuple(dict.fromkeys(terms)), exact))
    return tuple(out)


@cache
def _skill_patterns() -> tuple[tuple[SeedSkill, re.Pattern[str]], ...]:
    out = []
    for skill in load_skill_seed():
        # Short terms (ML, FIX, Rust, Epic) only match as written; the rest ignore case.
        alts = "|".join(
            re.escape(a) if a in skill.case_sensitive else f"(?i:{re.escape(a)})"
            for a in sorted(skill.aliases, key=len, reverse=True)
        )
        # Skill names contain + # . so word boundaries are spelled out by hand.
        out.append((skill, re.compile(rf"(?<![\w+#.])(?:{alts})(?![\w+#]|\.\w)")))
    return tuple(out)


def match_skills(text: str) -> dict[str, int]:
    """Seed-taxonomy skill name -> mention count in `text` (same matcher as `extract_skills`).

    Used on resumes (P2-4) so JD and resume keywords come from one vocabulary.
    """
    found: dict[str, int] = {}
    for skill, rx in _skill_patterns():
        n = len(rx.findall(text))
        if n:
            found[skill.name] = n
    return dict(sorted(found.items()))


_OPTIONAL_HEADER_RE = re.compile(
    r"\b(?:nice[- ]to[- ]have|preferred|bonus|plus|desirable|good to have|ideally)\b", re.I
)
_REQUIRED_HEADER_RE = re.compile(
    r"\b(?:requirements?|required|qualifications|must[- ]have|what you(?:'|’)ll|you have|you bring|"
    r"responsibilities|about you|what we(?:'|’)re looking for|who you are)\b",
    re.I,
)


def _sections(text: str) -> list[tuple[str, bool]]:
    """Split into lines tagged optional=True when under a "nice to have" style header."""
    optional = False
    out = []
    for line in text.splitlines():
        stripped = line.strip()
        if 0 < len(stripped) <= 80 and not stripped.startswith(("-", "•", "*")):
            if _OPTIONAL_HEADER_RE.search(stripped):
                optional = True
            elif _REQUIRED_HEADER_RE.search(stripped):
                optional = False
        out.append((line, optional))
    return out


def tag_optional_lines(text: str) -> list[tuple[str, bool]]:
    """Public form of the line tagger: (line, under a "nice to have" header)."""
    return _sections(text)


def extract_skills(posting: JobPosting) -> list[SkillMention]:
    """Seed-taxonomy skills mentioned in the title or description, sorted by name.

    `is_required` is False only when every mention sits under a "nice to have" /
    "preferred" style header.
    """
    lines = [(posting.title, False), *_sections(posting.description_text)]
    found: dict[str, list[bool]] = {}
    for skill, rx in _skill_patterns():
        for line, optional in lines:
            n = len(rx.findall(line))
            if n:
                found.setdefault(skill.name, []).extend([optional] * n)
    by_name = {s.name: s for s in load_skill_seed()}
    return [
        SkillMention(
            name=name,
            category=by_name[name].category,
            industry_sector=by_name[name].industry_sector,
            mention_count=len(flags),
            is_required=not all(flags),
        )
        for name, flags in sorted(found.items())
    ]


# --- all together ----------------------------------------------------------------

@dataclass(frozen=True)
class Enrichment:
    work_mode: WorkMode
    seniority_level: Seniority
    industry_sector: str
    skills: list[SkillMention] = field(default_factory=list)


def enrich_posting(posting: JobPosting, sector_override: str | None = None) -> Enrichment:
    return Enrichment(
        work_mode=infer_work_mode(posting),
        seniority_level=infer_seniority(posting),
        industry_sector=infer_industry(posting, sector_override),
        skills=extract_skills(posting),
    )
