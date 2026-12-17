"""Skill-Graph match score: the JD's skills against the candidate's verified Graph 3 evidence (P2-4).

    with driver_from_env() as driver:
        report = skill_graph_match(driver, "cand_01", JobDescription(title, text), resume=parsed)

JD skills are found with the graph's own vocabulary (every `:Skill` name and alias,
provisional ones included, so a JD asking for an excluded "Solidity" is caught), then
scored by `api.graph.skill_coverage`: a verified skill 1.0, a `TRANSFERS_TO` path its
weight product, a missing or excluded skill 0. The score is the weighted mean (required
1, "nice to have" 0.5). Deterministic for a given graph state.

When a parsed resume is passed, any excluded skill it names is reported
(`excluded_mentions`): the resume claims something the candidate ruled out.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import TYPE_CHECKING

from pipelines.transform.enrich import tag_optional_lines
from pipelines.transform.models import JobPosting
from pydantic import BaseModel, Field

from ats_scorer.score import PREFERRED_WEIGHT, REQUIRED_WEIGHT, JobDescription, _posting

if TYPE_CHECKING:
    from neo4j import Driver
    from resume_parser import ParsedResume


@dataclass(frozen=True)
class GraphVocabulary:
    terms: dict[str, str]  # surface name (any case as stored) -> canonical skill name

    def patterns(self) -> list[tuple[str, re.Pattern[str]]]:
        by_canon: dict[str, list[str]] = {}
        for term, canon in self.terms.items():
            by_canon.setdefault(canon, []).append(term)
        out = []
        for canon, terms in sorted(by_canon.items()):
            alts = "|".join(
                re.escape(t) if (len(t) <= 4 or (t.isupper() and len(t) <= 5)) else f"(?i:{re.escape(t)})"
                for t in sorted(set(terms), key=len, reverse=True)
            )
            out.append((canon, re.compile(rf"(?<![\w+#.])(?:{alts})(?![\w+#]|\.\w)")))
        return out


def graph_vocabulary(driver: Driver, *, database: str | None = None) -> GraphVocabulary:
    query = """
    MATCH (s:Skill)
    OPTIONAL MATCH (s)-[:ALIAS_OF]->(c:Skill)
    RETURN s.name AS term, coalesce(c.name, s.name) AS canonical
    """
    with driver.session(database=database) as session:
        return GraphVocabulary({r["term"]: r["canonical"] for r in session.run(query)})


@dataclass(frozen=True)
class JdSkill:
    skill: str
    required: bool


def extract_graph_skills(jd: JobPosting | JobDescription, vocab: GraphVocabulary) -> list[JdSkill]:
    """Canonical graph skills the JD names; required unless every mention is under a "nice to have" header."""
    posting = _posting(jd)
    lines = [(posting.title, False), *tag_optional_lines(posting.description_text)]
    patterns = vocab.patterns()
    found: dict[str, list[bool]] = {}
    for line, optional in lines:
        # Longest match wins, so "AWS Kinesis" is not also read as "AWS" (Amazon Web Services).
        spans = sorted(((m.start(), m.end(), canon) for canon, rx in patterns for m in rx.finditer(line)),
                       key=lambda t: (t[0] - t[1], t[0]))
        taken: list[tuple[int, int]] = []
        for start, end, canon in spans:
            if all(end <= a or start >= b for a, b in taken):
                taken.append((start, end))
                found.setdefault(canon, []).append(optional)
    return [JdSkill(name, not all(flags)) for name, flags in sorted(found.items())]


class RequirementMatch(BaseModel):
    skill: str
    required: bool
    status: str  # direct | transfer | missing | excluded | unknown
    score: float
    path: list[str] = Field(default_factory=list)


class SkillGraphReport(BaseModel):
    candidate_id: str
    skill_graph_match_score: float  # 0..1
    requirements: list[RequirementMatch] = Field(default_factory=list)
    excluded_required: list[str] = Field(default_factory=list)  # the JD asks for something the candidate ruled out
    excluded_mentions: list[str] = Field(default_factory=list)  # the resume names an excluded skill
    notes: list[str] = Field(default_factory=list)


def combine(requirements: list[RequirementMatch]) -> float:
    """Weighted mean of per-skill scores (required 1, preferred 0.5); 0 with no requirements."""
    total = sum(REQUIRED_WEIGHT if r.required else PREFERRED_WEIGHT for r in requirements)
    got = sum((REQUIRED_WEIGHT if r.required else PREFERRED_WEIGHT) * r.score for r in requirements)
    return round(got / total, 4) if total else 0.0


def skill_graph_match(driver: Driver, candidate_id: str, jd: JobPosting | JobDescription, *,
                      resume: ParsedResume | None = None, resume_version_id: str | None = None,
                      max_hops: int = 2, database: str | None = None) -> SkillGraphReport:
    from api.graph import exclusion_set, find_excluded_mentions, skill_coverage

    wanted = extract_graph_skills(jd, graph_vocabulary(driver, database=database))
    coverage = skill_coverage(driver, candidate_id, [w.skill for w in wanted], max_hops=max_hops,
                              resume_version_id=resume_version_id, database=database)
    reqs = [
        RequirementMatch(skill=w.skill, required=w.required, status=m.status.value, score=m.score, path=list(m.path))
        for w, m in zip(wanted, coverage, strict=True)
    ]
    report = SkillGraphReport(candidate_id=candidate_id, skill_graph_match_score=combine(reqs), requirements=reqs,
                              excluded_required=[r.skill for r in reqs if r.status == "excluded"])
    if not reqs:
        report.notes.append("no skills from the graph vocabulary found in the job description")
    if resume is not None:
        excl = exclusion_set(driver, candidate_id, database=database)
        report.excluded_mentions = sorted({skill for skill, _ in find_excluded_mentions(resume.all_text(), excl)})
    return report
