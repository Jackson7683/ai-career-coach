"""Load the shared skill taxonomy in `ontology/cypher/seed_transferability.cql` (P2-2).

    from api.graph import apply_seed, driver_from_env, seed_counts
    with driver_from_env() as driver:
        apply_seed(driver)          # idempotent: every statement MERGEs on a P2-1 unique key
        print(seed_counts(driver))

`scripts/seed_neo4j_taxonomy.py` (`npm run graph:seed`) wraps this. Apply the schema
first (`npm run graph:schema`): the seed's MERGEs rely on its uniqueness constraints.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

from api.graph.schema import REPO_ROOT

if TYPE_CHECKING:
    from neo4j import Driver

SEED_PATH = REPO_ROOT / "ontology" / "cypher" / "seed_transferability.cql"


def split_cypher(text: str) -> list[str]:
    """Split a Cypher script on `;` outside string literals; drop whole-line `//` comments.

    Unlike `schema.split_statements`, string literals are kept as written: the seed's
    justifications contain semicolons ("... concepts; K8s adds ...").
    """
    lines = [ln for ln in text.splitlines() if not ln.lstrip().startswith("//")]
    body = "\n".join(lines)
    statements, current, quote, i = [], [], None, 0
    while i < len(body):
        ch = body[i]
        if quote:
            current.append(ch)
            if ch == "\\" and i + 1 < len(body):
                current.append(body[i + 1])
                i += 1
            elif ch == quote:
                quote = None
        elif ch in "\"'`":
            quote = ch
            current.append(ch)
        elif ch == ";":
            statements.append("".join(current))
            current = []
        else:
            current.append(ch)
        i += 1
    if quote:
        raise ValueError("unterminated string literal in Cypher script")
    statements.append("".join(current))
    return [s.strip() for s in statements if s.strip()]


def load_seed_statements(path: Path = SEED_PATH) -> list[str]:
    return split_cypher(path.read_text(encoding="utf-8"))


def apply_seed(driver: Driver, path: Path = SEED_PATH, *, database: str | None = None) -> int:
    """Run every seed statement in one transaction (all or nothing). Returns the statement count."""
    statements = load_seed_statements(path)

    def work(tx) -> None:
        for statement in statements:
            tx.run(statement).consume()

    with driver.session(database=database) as session:
        session.execute_write(work)
    return len(statements)


@dataclass(frozen=True)
class SeedCounts:
    categories: int
    canonical_skills: int
    aliases: int
    certifications: int
    drivers: int
    tracks: int
    archetypes: int
    transfers: int

    def as_dict(self) -> dict[str, int]:
        return dict(self.__dict__)


def seed_counts(driver: Driver, *, database: str | None = None) -> SeedCounts:
    """What the shared taxonomy holds now (candidate-created provisional skills left out)."""
    query = """
    CALL () { MATCH (n:SkillCategory) RETURN count(n) AS categories }
    CALL () { MATCH (s:Skill) WHERE NOT (s)-[:ALIAS_OF]->() AND coalesce(s.provisional, false) = false
              RETURN count(s) AS canonical_skills }
    CALL () { MATCH (:Skill)-[r:ALIAS_OF]->(:Skill) RETURN count(r) AS aliases }
    CALL () { MATCH (n:Certification) RETURN count(n) AS certifications }
    CALL () { MATCH (n:CareerDriver) RETURN count(n) AS drivers }
    CALL () { MATCH (n:CareerTrack) RETURN count(n) AS tracks }
    CALL () { MATCH (n:RoleArchetype) RETURN count(n) AS archetypes }
    CALL () { MATCH (:Skill)-[r:TRANSFERS_TO]->(:Skill) RETURN count(r) AS transfers }
    RETURN categories, canonical_skills, aliases, certifications, drivers, tracks, archetypes, transfers
    """
    # notifications off: `provisional` is absent until a profile creates a provisional skill (01N52 warning)
    with driver.session(database=database, notifications_min_severity="OFF") as session:
        row = session.run(query).single()
    return SeedCounts(**row.data())
