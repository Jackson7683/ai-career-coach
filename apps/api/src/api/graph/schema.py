"""Apply and verify the Neo4j schema in `ontology/cypher/schema.cypher` (P2-1).

    from api.graph import apply_schema, driver_from_env, verify_schema
    with driver_from_env() as driver:
        apply_schema(driver)                # idempotent: every statement is IF NOT EXISTS
        report = verify_schema(driver)      # compares SHOW CONSTRAINTS / SHOW INDEXES by name
        assert report.ok, report.problems

`scripts/apply_neo4j_schema.py` wraps this for the command line. Neo4j 5 Community
runs schema commands one per transaction, so each statement gets its own auto-commit
run. Only the constructs used in schema.cypher are parsed: named uniqueness
constraints, named range / text / fulltext indexes on nodes or relationships, and
`DROP CONSTRAINT|INDEX name IF EXISTS` for retired objects.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from neo4j import Driver

REPO_ROOT = Path(__file__).resolve().parents[5]
SCHEMA_PATH = REPO_ROOT / "ontology" / "cypher" / "schema.cypher"

DEFAULT_URI = "bolt://localhost:7687"
DEFAULT_USER = "neo4j"
DEFAULT_PASSWORD = "neo4j_local_pw"  # the local Docker stack's default (.env.example)

_PROPS_RE = re.compile(r"\b\w+\.(\w+)")
_CONSTRAINT_RE = re.compile(
    r"^CREATE\s+CONSTRAINT\s+(?P<name>\w+)\s+IF\s+NOT\s+EXISTS\s+"
    r"FOR\s+\(\w+:(?P<label>\w+)\)\s+REQUIRE\s+(?P<props>.+?)\s+IS\s+UNIQUE$",
    re.IGNORECASE | re.DOTALL,
)
_DROP_RE = re.compile(r"^DROP\s+(?P<what>CONSTRAINT|INDEX)\s+(?P<name>\w+)\s+IF\s+EXISTS$", re.IGNORECASE)
_INDEX_RE = re.compile(
    r"^CREATE\s+(?:(?P<kind>RANGE|TEXT|FULLTEXT)\s+)?INDEX\s+(?P<name>\w+)\s+IF\s+NOT\s+EXISTS\s+"
    r"FOR\s+(?:\(\w+:(?P<label>\w+)\)|\(\)-\[\w+:(?P<rel>\w+)\]-\(\))\s+"
    r"ON\s+(?:EACH\s+)?(?P<props>[\[(].+[\])])$",
    re.IGNORECASE | re.DOTALL,
)


@dataclass(frozen=True)
class SchemaObject:
    """One constraint or index, in the shape SHOW CONSTRAINTS / SHOW INDEXES reports it."""

    name: str
    category: str  # "constraint" | "index" | "drop" (retired: must not exist)
    type: str  # UNIQUENESS | RANGE | TEXT | FULLTEXT
    entity_type: str  # NODE | RELATIONSHIP
    labels_or_types: tuple[str, ...]
    properties: tuple[str, ...]


@dataclass
class SchemaReport:
    expected: int
    missing: list[str] = field(default_factory=list)
    retired_present: list[str] = field(default_factory=list)  # DROP'd in the file but still in the database
    mismatched: list[str] = field(default_factory=list)
    not_online: list[str] = field(default_factory=list)
    extra: list[str] = field(default_factory=list)  # in the database, not in the file: reported, not a failure

    @property
    def ok(self) -> bool:
        return not (self.missing or self.mismatched or self.not_online or self.retired_present)

    @property
    def problems(self) -> list[str]:
        return (
            [f"missing: {n}" for n in self.missing]
            + [f"different definition: {n}" for n in self.mismatched]
            + [f"not online: {n}" for n in self.not_online]
            + [f"retired but still present: {n}" for n in self.retired_present]
        )


def split_statements(text: str) -> list[str]:
    """Split a .cypher file into statements: drop `//` comment lines, split on `;`."""
    lines = [ln for ln in text.splitlines() if not ln.lstrip().startswith("//")]
    body = "\n".join(lines)
    return [" ".join(s.split()) for s in body.split(";") if s.strip()]


def load_statements(path: Path = SCHEMA_PATH) -> list[str]:
    return split_statements(path.read_text(encoding="utf-8"))


def parse_statement(statement: str) -> SchemaObject:
    if m := _DROP_RE.match(statement):
        return SchemaObject(m["name"], "drop", m["what"].upper(), "", (), ())
    if m := _CONSTRAINT_RE.match(statement):
        return SchemaObject(
            name=m["name"],
            category="constraint",
            type="UNIQUENESS",
            entity_type="NODE",
            labels_or_types=(m["label"],),
            properties=tuple(_PROPS_RE.findall(m["props"])),
        )
    if m := _INDEX_RE.match(statement):
        return SchemaObject(
            name=m["name"],
            category="index",
            type=(m["kind"] or "RANGE").upper(),
            entity_type="RELATIONSHIP" if m["rel"] else "NODE",
            labels_or_types=(m["rel"] or m["label"],),
            properties=tuple(_PROPS_RE.findall(m["props"])),
        )
    raise ValueError(f"unsupported schema statement (expected a named IF NOT EXISTS constraint or index): {statement}")


def expected_objects(path: Path = SCHEMA_PATH) -> list[SchemaObject]:
    """Constraints and indexes the file creates (retired `DROP` entries left out)."""
    return [o for o in map(parse_statement, load_statements(path)) if o.category != "drop"]


def retired_names(path: Path = SCHEMA_PATH) -> list[str]:
    return [o.name for o in map(parse_statement, load_statements(path)) if o.category == "drop"]


def apply_schema(driver: Driver, path: Path = SCHEMA_PATH, *, database: str | None = None,
                 await_seconds: int = 300) -> list[str]:
    """Run every statement in `path` (each in its own transaction), then wait for indexes to come online."""
    statements = load_statements(path)
    for statement in statements:
        parse_statement(statement)  # refuse anything this module can't verify before touching the database
    with driver.session(database=database) as session:
        for statement in statements:
            session.run(statement).consume()
        session.run("CALL db.awaitIndexes($seconds)", seconds=await_seconds).consume()
    return statements


def _rows(driver: Driver, query: str, database: str | None) -> list[dict[str, Any]]:
    with driver.session(database=database) as session:
        return [r.data() for r in session.run(query)]


def verify_schema(driver: Driver, path: Path = SCHEMA_PATH, *, database: str | None = None) -> SchemaReport:
    """Compare the database's constraints and indexes with `path`, by name."""
    expected = expected_objects(path)
    constraints = {
        r["name"]: r
        for r in _rows(driver, "SHOW CONSTRAINTS YIELD name, type, entityType, labelsOrTypes, properties", database)
    }
    indexes = {
        r["name"]: r
        for r in _rows(
            driver, "SHOW INDEXES YIELD name, type, entityType, labelsOrTypes, properties, state, owningConstraint",
            database,
        )
    }
    report = SchemaReport(expected=len(expected))
    for obj in expected:
        actual = (constraints if obj.category == "constraint" else indexes).get(obj.name)
        if actual is None:
            report.missing.append(obj.name)
            continue
        actual_type = actual["type"].removeprefix("NODE_").removeprefix("PROPERTY_")
        if (
            actual_type != obj.type
            or actual["entityType"] != obj.entity_type
            or tuple(actual["labelsOrTypes"] or ()) != obj.labels_or_types
            or tuple(actual["properties"] or ()) != obj.properties
        ):
            report.mismatched.append(obj.name)
        if obj.category == "index" and actual["state"] != "ONLINE":
            report.not_online.append(obj.name)
        if obj.category == "constraint":
            backing = indexes.get(obj.name)  # a uniqueness constraint owns a range index of the same name
            if backing is not None and backing["state"] != "ONLINE":
                report.not_online.append(obj.name)
    retired = retired_names(path)
    report.retired_present = [n for n in retired if n in constraints or n in indexes]
    names = {o.name for o in expected} | set(retired)
    report.extra = sorted(
        n for n, r in {**constraints, **indexes}.items()
        if n not in names and r.get("type") != "LOOKUP" and not r.get("owningConstraint")
    )
    return report


def driver_from_env() -> Driver:
    """Driver for NEO4J_URI / NEO4J_USER / NEO4J_PASSWORD (from the shell, `.env` or `.env.local`)."""
    from neo4j import GraphDatabase

    from pipelines.envfile import load_env_files

    load_env_files()
    uri = os.environ.get("NEO4J_URI", DEFAULT_URI)
    auth = (os.environ.get("NEO4J_USER", DEFAULT_USER), os.environ.get("NEO4J_PASSWORD", DEFAULT_PASSWORD))
    return GraphDatabase.driver(uri, auth=auth)
