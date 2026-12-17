"""Turn P2-4 score reports into a warehouse match run (P2-5).

    ats = score_resume(parsed, jd)
    graph = skill_graph_match(driver, candidate_id, jd, resume=parsed)      # optional
    run = build_match_run(candidate_id, posting_key, ats, graph, job_track=posting_track(driver, jd.title))
    record_match_runs(conn, [run]); conn.commit()

Per-skill coverage uses the ATS keyword list (the warehouse vocabulary, so skill keys
join `dim_skills`). Where the Skill-Graph report scored the same skill (same name,
case-insensitive) its verdict wins: direct = covered, transfer = transferable,
excluded = excluded, missing = missing. Otherwise a skill found in the resume is
covered and one not found is missing.
"""

from __future__ import annotations

import re
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from pipelines.warehouse.match_runs import MatchRun, MatchSkill

from ats_scorer.graph import SkillGraphReport
from ats_scorer.score import AtsReport

if TYPE_CHECKING:
    from neo4j import Driver

SCORER_VERSION = "p2-4.1"
_GRAPH_COVERAGE = {"direct": "covered", "transfer": "transferable", "excluded": "excluded", "missing": "missing"}
_STOP = {"and", "of", "the", "for", "a", "an", "to", "in", "at", "i", "ii", "iii", "iv", "&", "/", "-"}
_ALIASES = {"sr": "senior", "jr": "junior", "swe": "software engineer", "eng": "engineer", "mgr": "manager",
            "rn": "registered nurse", "tpm": "technical program manager"}


def build_match_run(candidate_id: str, posting_key: str, ats: AtsReport, graph: SkillGraphReport | None = None, *,
                    job_track: str | None = None, career_goal_id: str | None = None,
                    run_at: datetime | None = None, scorer_version: str = SCORER_VERSION) -> MatchRun:
    verdicts = {r.skill.casefold(): _GRAPH_COVERAGE.get(r.status) for r in graph.requirements} if graph else {}
    skills = []
    for hit in ats.keywords:
        coverage = verdicts.get(hit.skill.casefold()) or ("covered" if hit.found else "missing")
        skills.append(MatchSkill(hit.skill, hit.required, coverage))
    return MatchRun(
        candidate_id=candidate_id, posting_key=posting_key,
        match_score=graph.skill_graph_match_score if graph else ats.keyword_coverage,
        ats_score=round(ats.ats_score / 100, 4), job_track=job_track, career_goal_id=career_goal_id,
        run_at=run_at or datetime.now(UTC), scorer_version=scorer_version, skills=tuple(skills),
    )


def _tokens(title: str) -> set[str]:
    words = re.findall(r"[a-z0-9+#&]+", title.lower())
    out: set[str] = set()
    for w in words:
        out |= set(_ALIASES.get(w, w).split())
    return out - _STOP


def best_track(title: str, archetypes: list[tuple[str, str]], *, threshold: float = 0.5) -> str | None:
    """Track of the archetype whose title words best appear in `title`, if enough of them do.

    `archetypes` is (archetype title, track name). An archetype qualifies when at least
    `threshold` of its words (after aliases such as Sr -> Senior, RN -> Registered Nurse)
    are in the posting title and at least two words are shared, so a lone "Manager" doesn't
    put an Engineering Manager on the nursing track. Best share wins, then more shared
    words, then the alphabetically first archetype title, so the answer is deterministic.
    """
    words = _tokens(title)
    best: tuple[float, int, str] | None = None
    for arch_title, track in sorted(archetypes):
        other = _tokens(arch_title)
        common = len(words & other)
        if not other or common < min(2, len(other)):
            continue
        share = common / len(other)
        if share >= threshold and (best is None or (share, common) > best[:2]):
            best = (share, common, track)
    return best[2] if best else None


def posting_track(driver: Driver, title: str, *, database: str | None = None) -> str | None:
    """The `:CareerTrack` name for a posting title, via the closest `:RoleArchetype` title."""
    query = "MATCH (r:RoleArchetype)-[:PART_OF_TRACK]->(t:CareerTrack) RETURN r.title AS title, t.name AS track"
    with driver.session(database=database) as session:
        archetypes = [(r["title"], r["track"]) for r in session.run(query)]
    return best_track(title, archetypes)
