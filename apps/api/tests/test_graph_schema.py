"""P2-1: Neo4j schema file checks (offline) and apply/verify against a live Neo4j (skips without one).

Live tests use the Docker stack's Neo4j (`npm run stack:up`) or NEO4J_TEST_URI /
NEO4J_TEST_USER / NEO4J_TEST_PASSWORD. They only add the schema's own constraints
and indexes (idempotent) and roll back every write, so they are safe on a dev database.
"""

from __future__ import annotations

import os
import uuid

import pytest

from api.graph import SCHEMA_PATH, apply_schema, expected_objects, load_statements, split_statements, verify_schema
from api.graph.schema import parse_statement

# Node labels the P2-1 task asks for, by sub-graph.
SKILL_GRAPH = {"Skill", "SkillCategory", "Certification"}
MARKET_GRAPH = {"Company", "JobPosting", "CareerTrack", "RoleArchetype", "CareerDriver"}
USER_GRAPH = {"Candidate", "CareerGoal", "Experience", "ResumeVersion", "ResumeBullet"}
PRIVATE_WITH_CANDIDATE_ID = USER_GRAPH - {"Candidate"}


def _unique_keys() -> dict[str, tuple[str, ...]]:
    return {o.labels_or_types[0]: o.properties for o in expected_objects() if o.category == "constraint"}


def test_every_required_label_has_a_unique_key():
    keys = _unique_keys()
    # :Experience is intentionally unconstrained (BLUEPRINT section 4): one per resume version.
    assert set(keys) == SKILL_GRAPH | MARKET_GRAPH | USER_GRAPH - {"Experience"}
    # Keys from the blueprint's core constraints.
    assert keys["Skill"] == ("name",)
    assert keys["Certification"] == ("name",)
    assert keys["CareerDriver"] == ("name",)
    for label in ("Candidate", "RoleArchetype", "JobPosting", "ResumeBullet", "CareerGoal", "ResumeVersion"):
        assert keys[label] == ("id",)


def test_private_nodes_are_indexed_by_candidate():
    indexed = {
        o.labels_or_types[0] for o in expected_objects() if o.category == "index" and o.properties == ("candidate_id",)
    }
    assert indexed == PRIVATE_WITH_CANDIDATE_ID


def test_statements_are_named_idempotent_and_unique():
    objects = expected_objects()
    names = [o.name for o in objects]
    assert len(names) == len(set(names))
    for statement in load_statements():
        assert " IF NOT EXISTS " in f" {statement} " or statement.startswith("DROP ") and statement.endswith(" IF EXISTS")


def test_no_vectors_in_neo4j():
    text = SCHEMA_PATH.read_text(encoding="utf-8")
    assert "VECTOR INDEX" not in text.upper()
    assert all("embedding" not in p or p == "embedding_id" for o in expected_objects() for p in o.properties)


def test_split_statements_drops_comments_and_blank_statements():
    text = "// header; with a semicolon\nCREATE INDEX a IF NOT EXISTS\nFOR (n:X) ON (n.p);\n\n  // tail\n;"
    assert split_statements(text) == ["CREATE INDEX a IF NOT EXISTS FOR (n:X) ON (n.p)"]


def test_parse_statement_shapes():
    rel = parse_statement("CREATE INDEX r IF NOT EXISTS FOR ()-[t:TRANSFERS_TO]-() ON (t.weight)")
    assert (rel.entity_type, rel.labels_or_types, rel.type) == ("RELATIONSHIP", ("TRANSFERS_TO",), "RANGE")
    ft = parse_statement("CREATE FULLTEXT INDEX f IF NOT EXISTS FOR (s:Skill) ON EACH [s.name, s.canonical_name]")
    assert (ft.type, ft.properties) == ("FULLTEXT", ("name", "canonical_name"))
    with pytest.raises(ValueError):
        parse_statement("CREATE CONSTRAINT FOR (c:Candidate) REQUIRE c.id IS UNIQUE")  # unnamed
    with pytest.raises(ValueError):
        parse_statement("MATCH (n) DETACH DELETE n")


# --- live Neo4j -------------------------------------------------------------------


@pytest.fixture(scope="module")
def neo4j_driver():
    neo4j = pytest.importorskip("neo4j")
    uri = os.environ.get("NEO4J_TEST_URI", "bolt://localhost:7687")
    auth = (os.environ.get("NEO4J_TEST_USER", "neo4j"), os.environ.get("NEO4J_TEST_PASSWORD", "neo4j_local_pw"))
    driver = neo4j.GraphDatabase.driver(uri, auth=auth, connection_timeout=3)
    try:
        driver.verify_connectivity()
    except Exception as exc:  # noqa: BLE001 - any connection problem means "no Neo4j here"
        driver.close()
        pytest.skip(f"Neo4j not reachable at {uri}: {exc}")
    yield driver
    driver.close()


def test_apply_is_idempotent_and_verifies(neo4j_driver):
    apply_schema(neo4j_driver)
    apply_schema(neo4j_driver)
    report = verify_schema(neo4j_driver)
    assert report.ok, report.problems
    assert report.expected == len(expected_objects())


@pytest.mark.parametrize("label,key", [("Skill", "name"), ("Candidate", "id"), ("JobPosting", "id"),
                                       ("ResumeBullet", "id"), ("CareerDriver", "name")])
def test_uniqueness_is_enforced(neo4j_driver, label, key):
    from neo4j.exceptions import ConstraintError

    apply_schema(neo4j_driver)
    value = f"__p2_1_test_{uuid.uuid4().hex}"
    with neo4j_driver.session() as session:
        tx = session.begin_transaction()
        try:
            tx.run(f"CREATE (:{label} {{{key}: $v}})", v=value).consume()
            with pytest.raises(ConstraintError):
                tx.run(f"CREATE (:{label} {{{key}: $v}})", v=value).consume()
        finally:
            tx.close()  # never committed: rolls back (the failed run may already have closed it)


def test_retired_constraint_is_dropped(neo4j_driver):
    # A database set up by the first P2-1 schema: constraint instead of the plain index.
    with neo4j_driver.session() as session:
        session.run("DROP INDEX experience_id IF EXISTS").consume()
        session.run("CREATE CONSTRAINT experience_id_unique IF NOT EXISTS "
                    "FOR (e:Experience) REQUIRE e.id IS UNIQUE").consume()
    assert verify_schema(neo4j_driver).retired_present == ["experience_id_unique"]
    apply_schema(neo4j_driver)
    report = verify_schema(neo4j_driver)
    assert report.ok, report.problems


def test_verify_reports_a_changed_definition(neo4j_driver, tmp_path):
    apply_schema(neo4j_driver)
    changed = SCHEMA_PATH.read_text(encoding="utf-8").replace(
        "FOR (co:Company) ON (co.name)", "FOR (co:Company) ON (co.industry_sector)"
    )
    path = tmp_path / "schema.cypher"
    path.write_text(changed, encoding="utf-8")
    report = verify_schema(neo4j_driver, path)
    assert report.mismatched == ["company_name"]
    assert not report.ok
