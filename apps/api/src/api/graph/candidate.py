"""Write a verified `CandidateProfile` into Graph 3, the candidate's private sub-graph (P2-3).

    from api.graph import CandidateProfile, driver_from_env, load_candidate
    profile = CandidateProfile.from_file("ontology/candidates/private/me.json")
    with driver_from_env() as driver:
        report = load_candidate(driver, profile)

Shape written (every node but `:Candidate` carries `candidate_id`):

    (:Candidate)-[:OWNS_VERSION]->(:ResumeVersion)-[:CONTAINS]->(:ResumeBullet)
    (:Candidate)-[:HELD]->(:Experience)-[:CONTAINS]->(:ResumeBullet)
    (:ResumeBullet)-[:DEMONSTRATES {proficiency, years_applied}]->(:Skill)
    (:Candidate)-[:HOLDS_CREDENTIAL {issued_date}]->(:Certification)
    (:Candidate)-[:EXCLUDES {reason, verified_date, source}]->(:Skill)
    (:Candidate)-[:PURSUES]->(:CareerGoal)-[:SEEKS_DRIVER {priority, source}]->(:CareerDriver)
    (:CareerGoal)-[:MAPS_TO {confidence, fit_reason, source}]->(:RoleArchetype)

Rules:
* The profile file is authoritative for what it holds. A reload replaces that resume
  version's experiences and bullets, the candidate's credentials, and every EXCLUDES /
  SEEKS_DRIVER / MAPS_TO edge with `source: "profile"`. Edges the candidate confirmed
  from an inferred signal (`source: "confirmed_signal"`, see `api.graph.signals`) and
  other resume versions are left alone. `JOB_INTERACTION` edges are never touched.
* Skill names resolve case-insensitively, aliases to their canonical skill ("Vert.x" ->
  "Java Vert.x"). A name not in the taxonomy becomes a `provisional: true` `:Skill`
  (reported, so it can be curated). Certifications, drivers and archetypes must exist.
* A skill both demonstrated and excluded (also through an alias) is refused before any write.
* Bullet node ids are `<resume_version_id>:<bullet id>`, since `ResumeBullet.id` is unique
  across all candidates. A resume version, goal or bullet id owned by another candidate is refused.
* Everything is written in one transaction.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from api.graph.profile import CandidateProfile, bullet_embedding_id

if TYPE_CHECKING:
    from neo4j import Driver, ManagedTransaction

PROFILE_SOURCE = "profile"
CONFIRMED_SIGNAL_SOURCE = "confirmed_signal"


class ProfileConflict(ValueError):
    """The profile contradicts itself or the graph (unknown reference, id owned by someone else, ...)."""


@dataclass
class LoadReport:
    candidate_id: str
    resume_version_id: str
    experiences: int = 0
    bullets: int = 0
    demonstrates: int = 0
    credentials: int = 0
    excludes: int = 0
    seeks_drivers: int = 0
    maps_to: int = 0
    resolved: dict[str, str] = field(default_factory=dict)  # name as written -> canonical, where they differ
    provisional_skills: list[str] = field(default_factory=list)  # created because the taxonomy lacks them


def bullet_node_id(resume_version_id: str, bullet_id: str) -> str:
    return f"{resume_version_id}:{bullet_id}"


_RESOLVE_SKILLS = """
UNWIND $names AS raw
OPTIONAL MATCH (s:Skill) WHERE toLower(s.name) = toLower(raw)
OPTIONAL MATCH (s)-[:ALIAS_OF]->(canon:Skill)
RETURN raw, s.name AS matched, coalesce(canon.name, s.name) AS canonical
"""


def resolve_skills(tx_or_session: Any, names: set[str] | list[str]) -> dict[str, str | None]:
    """Map each name to its canonical `:Skill` name (None if the taxonomy lacks it).

    Case-insensitive; an exact-case match wins when two nodes differ only by case.
    """
    best: dict[str, tuple[bool, str]] = {}
    for row in tx_or_session.run(_RESOLVE_SKILLS, names=sorted(set(names))):
        raw, matched, canonical = row["raw"], row["matched"], row["canonical"]
        if canonical is None:
            continue
        exact = matched == raw
        if raw not in best or (exact and not best[raw][0]):
            best[raw] = (exact, canonical)
    return {n: best[n][1] if n in best else None for n in names}


def _missing(tx: ManagedTransaction, label: str, key: str, values: list[str]) -> list[str]:
    if not values:
        return []
    found = {r["v"] for r in tx.run(f"MATCH (n:{label}) WHERE n.{key} IN $values RETURN n.{key} AS v", values=values)}
    return sorted(set(values) - found)


def _check_references(tx: ManagedTransaction, profile: CandidateProfile) -> None:
    problems = []
    if m := _missing(tx, "Certification", "name", [c.name for c in profile.credentials]):
        problems.append(f"unknown certifications: {', '.join(m)}")
    if profile.goal:
        if m := _missing(tx, "CareerDriver", "name", [d.driver for d in profile.goal.seeks_drivers]):
            problems.append(f"unknown career drivers: {', '.join(m)}")
        if m := _missing(tx, "RoleArchetype", "id", [a.archetype_id for a in profile.goal.maps_to]):
            problems.append(f"unknown role archetypes: {', '.join(m)}")
    if problems:
        raise ProfileConflict("; ".join(problems) + " (load the seed taxonomy first: npm run graph:seed)")


def _check_ownership(tx: ManagedTransaction, profile: CandidateProfile) -> None:
    rv = profile.resume_version.id
    rows = tx.run(
        """
        MATCH (n) WHERE ((n:ResumeVersion AND n.id = $rv) OR (n:CareerGoal AND n.id = $goal)
                         OR (n:ResumeBullet AND n.id IN $bullets))
                    AND n.candidate_id <> $cid
        RETURN labels(n)[0] AS label, n.id AS id
        """,
        rv=rv, goal=profile.goal.id if profile.goal else None, cid=profile.candidate.id,
        bullets=[bullet_node_id(rv, b.id) for b in profile.bullets],
    )
    taken = [f"{r['label']} {r['id']}" for r in rows]
    if taken:
        raise ProfileConflict(f"ids already used by another candidate: {', '.join(taken)}")


def _resolve(tx: ManagedTransaction, profile: CandidateProfile, report: LoadReport) -> dict[str, str]:
    """name as written -> canonical name; creates provisional skills for unknown names."""
    resolved = resolve_skills(tx, profile.skill_names())
    unknown = sorted(n for n, c in resolved.items() if c is None)
    if unknown:
        tx.run(
            "UNWIND $names AS n MERGE (s:Skill {name: n}) "
            "ON CREATE SET s.canonical_name = n, s.provisional = true, s.created_by = 'candidate_profile'",
            names=unknown,
        ).consume()
        report.provisional_skills = unknown
    mapping = {n: (c or n) for n, c in resolved.items()}
    report.resolved = {n: c for n, c in mapping.items() if n != c}

    claimed = {mapping[c.skill]: b.id for b in profile.bullets for c in b.skills}
    clash = sorted(set(claimed) & {mapping[x.skill] for x in profile.excludes})
    if clash:
        raise ProfileConflict(
            "skills both demonstrated and excluded after alias resolution: "
            + ", ".join(f"{s} (bullet {claimed[s]})" for s in clash)
        )
    return mapping


def _write(tx: ManagedTransaction, profile: CandidateProfile, report: LoadReport) -> None:
    _check_references(tx, profile)
    _check_ownership(tx, profile)
    skill = _resolve(tx, profile, report)
    cid, rv = profile.candidate.id, profile.resume_version.id

    tx.run(
        """
        MERGE (c:Candidate {id: $cid}) SET c.name = $name
        MERGE (v:ResumeVersion {id: $rv})
        SET v.candidate_id = $cid, v.version_tag = $tag, v.created_at = $created_at
        MERGE (c)-[:OWNS_VERSION]->(v)
        """,
        cid=cid, name=profile.candidate.name, rv=rv,
        tag=profile.resume_version.version_tag, created_at=profile.resume_version.created_at,
    ).consume()

    experiences = [
        {
            "id": e.id, "company": e.company, "role": e.role,
            "start_date": e.start_date.isoformat() if e.start_date else None,
            "end_date": e.end_date.isoformat() if e.end_date else None,
            "tenure_months": e.tenure_months,
            "bullets": [
                {
                    "id": bullet_node_id(rv, b.id), "local_id": b.id, "text": b.text,
                    "embedding_id": bullet_embedding_id(rv, b),
                    "skills": [
                        {"name": skill[c.skill],
                         "proficiency": c.proficiency.value if c.proficiency else None,
                         "years_applied": c.years_applied}
                        for c in b.skills
                    ],
                }
                for b in e.bullets
            ],
        }
        for e in profile.experiences
    ]
    keep_bullets = [b["id"] for e in experiences for b in e["bullets"]]

    # Drop this version's experiences / bullets the file no longer has.
    tx.run(
        """
        MATCH (b:ResumeBullet {candidate_id: $cid, resume_version_id: $rv})
        WHERE NOT b.id IN $keep DETACH DELETE b
        """,
        cid=cid, rv=rv, keep=keep_bullets,
    ).consume()
    tx.run(
        """
        MATCH (e:Experience {candidate_id: $cid, resume_version_id: $rv})
        WHERE NOT e.id IN $keep DETACH DELETE e
        """,
        cid=cid, rv=rv, keep=[e["id"] for e in experiences],
    ).consume()

    tx.run(
        """
        MATCH (c:Candidate {id: $cid}), (v:ResumeVersion {id: $rv})
        UNWIND $experiences AS exp
        MERGE (e:Experience {id: exp.id, candidate_id: $cid, resume_version_id: $rv})
        SET e.company = exp.company, e.role = exp.role, e.start_date = exp.start_date,
            e.end_date = exp.end_date, e.tenure_months = exp.tenure_months
        MERGE (c)-[:HELD]->(e)
        WITH v, e, exp
        UNWIND exp.bullets AS bl
        MERGE (b:ResumeBullet {id: bl.id})
        SET b.candidate_id = $cid, b.resume_version_id = $rv, b.experience_id = exp.id,
            b.local_id = bl.local_id, b.text = bl.text, b.embedding_id = bl.embedding_id
        MERGE (e)-[:CONTAINS]->(b)
        MERGE (v)-[:CONTAINS]->(b)
        WITH b, bl
        OPTIONAL MATCH (b)-[old:DEMONSTRATES]->()
        DELETE old
        WITH DISTINCT b, bl
        UNWIND bl.skills AS sk
        MATCH (s:Skill {name: sk.name})
        MERGE (b)-[d:DEMONSTRATES]->(s)
        SET d.proficiency = sk.proficiency, d.years_applied = sk.years_applied
        """,
        cid=cid, rv=rv, experiences=experiences,
    ).consume()
    report.experiences = len(experiences)
    report.bullets = len(keep_bullets)
    report.demonstrates = len({(b["id"], s["name"]) for e in experiences for b in e["bullets"] for s in b["skills"]})

    tx.run(
        """
        MATCH (c:Candidate {id: $cid})
        OPTIONAL MATCH (c)-[old:HOLDS_CREDENTIAL]->()
        DELETE old
        WITH DISTINCT c
        UNWIND $creds AS cr
        MATCH (cert:Certification {name: cr.name})
        MERGE (c)-[h:HOLDS_CREDENTIAL]->(cert)
        SET h.issued_date = cr.issued_date
        """,
        cid=cid,
        creds=[{"name": c.name, "issued_date": c.issued_date.isoformat() if c.issued_date else None}
               for c in profile.credentials],
    ).consume()
    report.credentials = len(profile.credentials)

    excludes = [{"name": skill[x.skill], "reason": x.reason, "verified_date": x.verified_date.isoformat()}
                for x in profile.excludes]
    tx.run(
        """
        MATCH (c:Candidate {id: $cid})
        OPTIONAL MATCH (c)-[old:EXCLUDES {source: $source}]->()
        DELETE old
        WITH DISTINCT c
        UNWIND $excludes AS x
        MATCH (s:Skill {name: x.name})
        MERGE (c)-[e:EXCLUDES]->(s)
        SET e.reason = x.reason, e.verified_date = x.verified_date, e.source = $source
        """,
        cid=cid, excludes=excludes, source=PROFILE_SOURCE,
    ).consume()
    report.excludes = len(excludes)

    if profile.goal:
        _write_goal(tx, profile, report)


def _write_goal(tx: ManagedTransaction, profile: CandidateProfile, report: LoadReport) -> None:
    goal = profile.goal
    assert goal is not None
    props = goal.model_dump(mode="json", exclude={"id", "seeks_drivers", "maps_to"})
    tx.run(
        """
        MATCH (c:Candidate {id: $cid})
        MERGE (g:CareerGoal {id: $gid})
        SET g += $props, g.candidate_id = $cid
        MERGE (c)-[:PURSUES]->(g)
        WITH g
        OPTIONAL MATCH (g)-[old:SEEKS_DRIVER|MAPS_TO {source: $source}]->()
        DELETE old
        WITH DISTINCT g
        CALL (g) {
          UNWIND $drivers AS dr
          MATCH (d:CareerDriver {name: dr.driver})
          MERGE (g)-[s:SEEKS_DRIVER]->(d)
          SET s.priority = dr.priority, s.source = $source
        }
        CALL (g) {
          UNWIND $maps AS m
          MATCH (ra:RoleArchetype {id: m.archetype_id})
          MERGE (g)-[t:MAPS_TO]->(ra)
          SET t.confidence = m.confidence, t.fit_reason = m.fit_reason, t.source = $source
        }
        """,
        cid=profile.candidate.id, gid=goal.id, props=props, source=PROFILE_SOURCE,
        drivers=[d.model_dump() for d in goal.seeks_drivers],
        maps=[m.model_dump() for m in goal.maps_to],
    ).consume()
    report.seeks_drivers = len(goal.seeks_drivers)
    report.maps_to = len(goal.maps_to)


def load_candidate(driver: Driver, profile: CandidateProfile, *, database: str | None = None) -> LoadReport:
    """Write `profile` into Graph 3 in one transaction (idempotent). Raises ProfileConflict on bad input."""
    report = LoadReport(candidate_id=profile.candidate.id, resume_version_id=profile.resume_version.id)
    with driver.session(database=database) as session:
        session.execute_write(_write, profile, report)
    return report


def delete_candidate(driver: Driver, candidate_id: str, *, database: str | None = None) -> int:
    """Remove a candidate and every private node scoped to them. Provisional skills stay. Returns nodes deleted."""
    with driver.session(database=database) as session:
        row = session.run(
            """
            CALL () {
              MATCH (n {candidate_id: $cid}) WHERE n:ResumeVersion OR n:ResumeBullet OR n:Experience OR n:CareerGoal
              DETACH DELETE n RETURN count(*) AS private
            }
            CALL () { MATCH (c:Candidate {id: $cid}) DETACH DELETE c RETURN count(*) AS candidates }
            RETURN private + candidates AS deleted
            """,
            cid=candidate_id,
        ).single()
    return row["deleted"]
