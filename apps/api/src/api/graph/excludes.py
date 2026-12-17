"""Hard `EXCLUDES` boundaries at query time (P2-3, BLUEPRINT "zero-hallucination guardrails").

An excluded skill is never counted as held, never reached through a `TRANSFERS_TO`
path (as the target or as a stop on the way), and never named in generated text:

    exclusions = exclusion_set(driver, "cand_01")          # canonical names + all aliases
    coverage = skill_coverage(driver, "cand_01", ["Postgres", "Kafka"])
    leaks = find_excluded_mentions(draft_text, exclusions)  # check LLM output before showing it

Every query is scoped by `candidate_id`.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from enum import StrEnum
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from neo4j import Driver

DEFAULT_MIN_WEIGHT = 0.40  # BLUEPRINT rubric: below this a transfer is "weak / reverse asymmetric"
MAX_HOPS_LIMIT = 4


@dataclass(frozen=True)
class Exclusion:
    skill: str  # canonical name
    reason: str | None
    source: str | None
    aliases: tuple[str, ...] = ()

    @property
    def terms(self) -> tuple[str, ...]:
        return (self.skill, *self.aliases)


@dataclass(frozen=True)
class ExclusionSet:
    candidate_id: str
    exclusions: tuple[Exclusion, ...] = ()

    @property
    def skills(self) -> set[str]:
        return {x.skill for x in self.exclusions}

    @property
    def terms(self) -> set[str]:
        return {t for x in self.exclusions for t in x.terms}

    def blocks(self, name: str) -> bool:
        folded = name.casefold()
        return any(folded == t.casefold() for t in self.terms)


def exclusion_set(driver: Driver, candidate_id: str, *, database: str | None = None) -> ExclusionSet:
    """The candidate's excluded skills, each with its canonical name and every alias."""
    query = """
    MATCH (:Candidate {id: $cid})-[x:EXCLUDES]->(s:Skill)
    OPTIONAL MATCH (s)-[:ALIAS_OF]->(canon:Skill)
    WITH x, coalesce(canon, s) AS root
    OPTIONAL MATCH (alias:Skill)-[:ALIAS_OF]->(root)
    RETURN root.name AS skill, x.reason AS reason, x.source AS source,
           [a IN collect(DISTINCT alias.name) WHERE a IS NOT NULL] AS aliases
    ORDER BY skill
    """
    with driver.session(database=database) as session:
        rows = list(session.run(query, cid=candidate_id))
    return ExclusionSet(candidate_id, tuple(
        Exclusion(r["skill"], r["reason"], r["source"], tuple(sorted(r["aliases"]))) for r in rows
    ))


def verified_skills(driver: Driver, candidate_id: str, *, resume_version_id: str | None = None,
                    database: str | None = None) -> list[str]:
    """Canonical skills the candidate's verified bullets demonstrate, never an excluded one."""
    query = """
    MATCH (b:ResumeBullet {candidate_id: $cid})-[:DEMONSTRATES]->(s:Skill)
    WHERE $rv IS NULL OR b.resume_version_id = $rv
    OPTIONAL MATCH (s)-[:ALIAS_OF]->(canon:Skill)
    WITH DISTINCT coalesce(canon, s) AS skill
    WHERE NOT EXISTS { MATCH (:Candidate {id: $cid})-[:EXCLUDES]->(x:Skill)
                       WHERE x = skill OR (x)-[:ALIAS_OF]->(skill) }
    RETURN skill.name AS name ORDER BY name
    """
    with driver.session(database=database) as session:
        return [r["name"] for r in session.run(query, cid=candidate_id, rv=resume_version_id)]


class Coverage(StrEnum):
    DIRECT = "direct"      # a verified bullet demonstrates the skill
    TRANSFER = "transfer"  # reached from a demonstrated skill over TRANSFERS_TO
    MISSING = "missing"    # in the taxonomy, no verified evidence or transfer path
    EXCLUDED = "excluded"  # the candidate excluded it: always score 0
    UNKNOWN = "unknown"    # not in the taxonomy


@dataclass(frozen=True)
class SkillMatch:
    requirement: str  # as asked
    skill: str | None  # canonical name, None if unknown
    status: Coverage
    score: float
    path: tuple[str, ...] = field(default=())  # demonstrated skill ... requirement, for TRANSFER


def _coverage_query(max_hops: int) -> str:
    # The hop bound can't be a parameter in Cypher; max_hops is validated as an int first.
    return f"""
    MATCH (c:Candidate {{id: $cid}})
    CALL (c) {{
      OPTIONAL MATCH (c)-[:EXCLUDES]->(x:Skill)
      OPTIONAL MATCH (x)-[:ALIAS_OF]->(xc:Skill)
      RETURN [n IN collect(DISTINCT x) + collect(DISTINCT xc) WHERE n IS NOT NULL] AS excluded
    }}
    CALL (c) {{
      OPTIONAL MATCH (b:ResumeBullet {{candidate_id: $cid}})-[:DEMONSTRATES]->(s:Skill)
      WHERE $rv IS NULL OR b.resume_version_id = $rv
      OPTIONAL MATCH (s)-[:ALIAS_OF]->(sc:Skill)
      RETURN [n IN collect(DISTINCT coalesce(sc, s)) WHERE n IS NOT NULL] AS held
    }}
    WITH excluded, [h IN held WHERE NOT h IN excluded] AS held
    UNWIND range(0, size($required) - 1) AS i
    WITH excluded, held, i, $required[i] AS raw
    OPTIONAL MATCH (r0:Skill) WHERE toLower(r0.name) = toLower(raw)
    OPTIONAL MATCH (r0)-[:ALIAS_OF]->(rc:Skill)
    WITH excluded, held, i, raw, coalesce(rc, r0) AS req
    ORDER BY i, CASE WHEN req IS NOT NULL AND toLower(raw) = toLower(req.name) THEN 0 ELSE 1 END
    WITH excluded, held, i, raw, head(collect(req)) AS req
    CALL (excluded, held, req) {{
      OPTIONAL MATCH p = (h:Skill)-[:TRANSFERS_TO*1..{max_hops}]->(req)
      WHERE h IN held
        AND all(r IN relationships(p) WHERE r.weight >= $min_weight)
        AND none(n IN nodes(p) WHERE n IN excluded)
      WITH p, reduce(score = 1.0, r IN relationships(p) | score * r.weight) AS score
      ORDER BY score DESC
      LIMIT 1
      RETURN [n IN nodes(p) | n.name] AS path, score
    }}
    RETURN i, raw, req.name AS skill,
           req IS NOT NULL AND req IN excluded AS is_excluded,
           req IS NOT NULL AND req IN held AS is_held,
           path, score
    ORDER BY i
    """


def skill_coverage(driver: Driver, candidate_id: str, required: list[str], *, max_hops: int = 2,
                   min_weight: float = DEFAULT_MIN_WEIGHT, resume_version_id: str | None = None,
                   database: str | None = None) -> list[SkillMatch]:
    """How the candidate's verified evidence covers each required skill, in order.

    Excluded skills score 0 even when the candidate's history would otherwise reach
    them, and transfer paths never pass through an excluded skill. A transfer scores
    the product of its edge weights (best path, at most `max_hops` edges, each >= `min_weight`).
    """
    if not isinstance(max_hops, int) or not 1 <= max_hops <= MAX_HOPS_LIMIT:
        raise ValueError(f"max_hops must be an int from 1 to {MAX_HOPS_LIMIT}")
    if not required:
        return []
    with driver.session(database=database) as session:
        rows = list(session.run(_coverage_query(max_hops), cid=candidate_id, required=list(required),
                                min_weight=min_weight, rv=resume_version_id))
    if not rows:
        raise LookupError(f"no candidate {candidate_id!r} in the graph")
    matches = []
    for r in rows:
        if r["skill"] is None:
            matches.append(SkillMatch(r["raw"], None, Coverage.UNKNOWN, 0.0))
        elif r["is_excluded"]:
            matches.append(SkillMatch(r["raw"], r["skill"], Coverage.EXCLUDED, 0.0))
        elif r["is_held"]:
            matches.append(SkillMatch(r["raw"], r["skill"], Coverage.DIRECT, 1.0))
        elif r["path"]:
            matches.append(SkillMatch(r["raw"], r["skill"], Coverage.TRANSFER, round(r["score"], 4), tuple(r["path"])))
        else:
            matches.append(SkillMatch(r["raw"], r["skill"], Coverage.MISSING, 0.0))
    return matches


def _term_pattern(term: str) -> re.Pattern[str]:
    # Acronyms in capitals ("FIX", "RN", "GL") match case-sensitively, so "fix the bug" is not "FIX".
    flags = 0 if (term.isupper() and len(term) <= 5) else re.IGNORECASE
    return re.compile(rf"(?<![\w.+#-]){re.escape(term)}(?![\w+#]|\.\w)", flags)


def find_excluded_mentions(text: str, exclusions: ExclusionSet) -> list[tuple[str, str]]:
    """(excluded canonical skill, matched text) for every excluded skill or alias named in `text`."""
    hits: list[tuple[str, str]] = []
    for x in exclusions.exclusions:
        for term in sorted(x.terms, key=len, reverse=True):
            for m in _term_pattern(term).finditer(text):
                hits.append((x.skill, m.group(0)))
    return sorted(set(hits))
