"""P2-3: candidate profile, EXCLUDES guard and inferred-signal buffer.

Offline tests check the profile format, the text guard and the in-memory buffer. Live
tests use the Docker stack's Neo4j (or NEO4J_TEST_URI / NEO4J_TEST_USER /
NEO4J_TEST_PASSWORD) and skip without it: they apply the schema and the seed taxonomy
(both idempotent MERGEs) and load throwaway candidates that are deleted afterwards.
The Redis buffer test uses REDIS_TEST_URL (default redis://localhost:6379/15).
"""

from __future__ import annotations

import copy
import json
import os
import uuid

import pytest
from api.graph import (
    EXAMPLE_PROFILE_PATH,
    CandidateProfile,
    Coverage,
    Exclusion,
    ExclusionSet,
    InMemorySignalBuffer,
    ProfileConflict,
    RedisSignalBuffer,
    Signal,
    SignalKind,
    apply_schema,
    apply_seed,
    confirm_signal,
    delete_candidate,
    exclusion_set,
    find_excluded_mentions,
    load_candidate,
    seed_counts,
    skill_coverage,
    verified_skills,
)
from api.graph.candidate import bullet_node_id
from api.graph.seed import load_seed_statements, split_cypher
from pydantic import ValidationError


def example_data() -> dict:
    return json.loads(EXAMPLE_PROFILE_PATH.read_text(encoding="utf-8"))


def profile_with(mutate=None, *, cid: str | None = None) -> CandidateProfile:
    data = copy.deepcopy(example_data())
    if cid:
        data["candidate"]["id"] = cid
        data["resume_version"]["id"] = f"rv_{cid}"
        data["goal"]["id"] = f"goal_{cid}"
    if mutate:
        mutate(data)
    return CandidateProfile.model_validate(data)


# --- offline: profile format -------------------------------------------------------


def test_example_profile_is_valid_and_fictional():
    profile = CandidateProfile.from_file(EXAMPLE_PROFILE_PATH)
    assert profile.candidate.id == "cand_example"
    assert {x.skill for x in profile.excludes} == {"PostgreSQL", "FIX", "Solidity"}
    assert all("(fictional)" in e.company for e in profile.experiences)


@pytest.mark.parametrize("mutate,message", [
    (lambda d: d["goal"].update(goal_mode="wandering"), "goal_mode"),
    (lambda d: d["goal"].update(goal_mode="concrete_role", target_title=None), "target_title"),
    (lambda d: d["goal"].update(weight_compensation=1.5), "less than or equal to 1"),
    (lambda d: d["goal"]["seeks_drivers"].append({"driver": "Social Impact", "priority": 1}), "priorities"),
    (lambda d: d["experiences"][0]["bullets"].append(dict(d["experiences"][1]["bullets"][0])), "bullet ids"),
    (lambda d: d["experiences"][0]["bullets"][0]["skills"].append({"skill": "solidity"}), "demonstrated and excluded"),
    (lambda d: d["experiences"][1].update(start_date="2030-01-01"), "end_date is before"),
    (lambda d: d.update(salary=1), "Extra inputs"),
    (lambda d: d["candidate"].update(id="has space"), "pattern"),
])
def test_invalid_profiles_are_refused(mutate, message):
    with pytest.raises(ValidationError, match=message):
        profile_with(mutate)


def test_concrete_role_goal_with_title_is_fine():
    profile = profile_with(lambda d: d["goal"].update(goal_mode="concrete_role", target_title="Staff Engineer"))
    assert profile.goal.target_title == "Staff Engineer"


def test_exploring_is_the_default_goal_mode():
    profile = profile_with(lambda d: d.update(goal={"id": "g"}))
    assert profile.goal.goal_mode == "exploring"
    assert profile.goal.target_title is None


# --- offline: text guard -----------------------------------------------------------


EXCL = ExclusionSet("c", (
    Exclusion("PostgreSQL", "r", "profile", ("PSQL", "Postgres")),
    Exclusion("FIX Protocol", "r", "profile", ("FIX",)),
    Exclusion("Solidity", "r", "profile"),
    Exclusion("Node.js", "r", "profile"),
))


@pytest.mark.parametrize("text,expected", [
    ("Tuned Postgres indexes for reporting.", {("PostgreSQL", "Postgres")}),
    ("Built FIX gateways and a POSTGRESQL replica.", {("FIX Protocol", "FIX"), ("PostgreSQL", "POSTGRESQL")}),
    ("Wrote solidity contracts.", {("Solidity", "solidity")}),
    ("Shipped Node.js services.", {("Node.js", "Node.js")}),
])
def test_excluded_mentions_are_found(text, expected):
    assert set(find_excluded_mentions(text, EXCL)) == expected


@pytest.mark.parametrize("text", [
    "Fixed flaky tests and helped fix the deploy pipeline.",  # "fix" is not the FIX acronym
    "Prefixed keys; FIXED-income desk support.",
    "Migrated from Sybase to Oracle.",
    "Postgresql-free stack",  # still a mention: see below
])
def test_ordinary_words_are_not_mentions(text):
    hits = find_excluded_mentions(text, EXCL)
    if "Postgresql" in text:
        assert hits == [("PostgreSQL", "Postgresql")]
    else:
        assert hits == []


def test_exclusion_set_blocks_aliases_case_insensitively():
    assert EXCL.blocks("postgres") and EXCL.blocks("FIX protocol") and not EXCL.blocks("Kafka")


# --- offline: seed splitting -------------------------------------------------------


def test_split_cypher_keeps_semicolons_inside_strings():
    text = '// head; note\nRETURN "a; b" AS x;\n  // c\nRETURN \'it\\\'s; ok\' AS y;\n'
    assert split_cypher(text) == ['RETURN "a; b" AS x', "RETURN 'it\\'s; ok' AS y"]


def test_seed_file_splits_into_merges():
    statements = load_seed_statements()
    assert len(statements) == 11
    assert all("MERGE" in s for s in statements)
    assert any("concepts; K8s adds" in s for s in statements)


# --- offline: signal buffer --------------------------------------------------------


def test_in_memory_buffer_aggregates_by_kind_and_value():
    buf = InMemorySignalBuffer()
    buf.record(Signal.exclude_skill("c1", "Solidity", evidence="SKIPPED jd_1"))
    merged = buf.record(Signal.exclude_skill("c1", "solidity", evidence="SKIPPED jd_2"))
    buf.record(Signal.seek_driver("c1", "Low Burnout", evidence="SAVED jd_3"))
    buf.record(Signal.seek_driver("c2", "Social Impact"))
    assert merged.count == 2 and merged.evidence == ("SKIPPED jd_1", "SKIPPED jd_2")
    assert [s.key for s in buf.pending("c1")] == ["exclude_skill:solidity", "seek_driver:low burnout"]
    assert buf.discard("c1", "seek_driver:low burnout") and not buf.discard("c1", "seek_driver:low burnout")
    assert [s.candidate_id for s in buf.pending("c2")] == ["c2"]


def test_signal_json_round_trip():
    s = Signal.seek_driver("c1", "IC Longevity", evidence="LIKED jd_9")
    assert Signal.from_json(s.to_json()) == s


# --- live Neo4j --------------------------------------------------------------------


@pytest.fixture(scope="module")
def graph():
    neo4j = pytest.importorskip("neo4j")
    uri = os.environ.get("NEO4J_TEST_URI", "bolt://localhost:7687")
    auth = (os.environ.get("NEO4J_TEST_USER", "neo4j"), os.environ.get("NEO4J_TEST_PASSWORD", "neo4j_local_pw"))
    driver = neo4j.GraphDatabase.driver(uri, auth=auth, connection_timeout=3)
    try:
        driver.verify_connectivity()
    except Exception as exc:  # noqa: BLE001 - any connection problem means "no Neo4j here"
        driver.close()
        pytest.skip(f"Neo4j not reachable at {uri}: {exc}")
    apply_schema(driver)
    apply_seed(driver)
    yield driver
    driver.close()


@pytest.fixture
def cid(graph):
    candidate_id = f"cand_test_{uuid.uuid4().hex[:10]}"
    yield candidate_id
    delete_candidate(graph, candidate_id)


def _count(driver, query: str, **params) -> int:
    with driver.session() as session:
        return session.run(query, **params).single()[0]


def test_seed_matches_p2_2_footprint(graph):
    counts = seed_counts(graph)
    assert counts.as_dict() == {"categories": 10, "canonical_skills": 85, "aliases": 52, "certifications": 16,
                                "drivers": 8, "tracks": 5, "archetypes": 18, "transfers": 55}
    apply_seed(graph)  # idempotent
    assert seed_counts(graph) == counts


def test_load_writes_graph_3_shape(graph, cid):
    report = load_candidate(graph, profile_with(cid=cid))
    assert (report.experiences, report.bullets, report.demonstrates) == (2, 4, 8)
    assert report.resolved["Vert.x"] == "Java Vert.x" and report.resolved["FIX"] == "FIX Protocol"
    assert report.provisional_skills in ([], ["Solidity"])  # created by whichever test loads first
    rv = f"rv_{cid}"
    assert _count(graph, "MATCH (:Candidate {id: $c})-[:OWNS_VERSION]->(:ResumeVersion {id: $rv})"
                         "-[:CONTAINS]->(b:ResumeBullet) RETURN count(b)", c=cid, rv=rv) == 4
    assert _count(graph, "MATCH (:Candidate {id: $c})-[:HELD]->(:Experience)-[:CONTAINS]->(b) RETURN count(b)",
                  c=cid) == 4
    assert _count(graph, "MATCH (n {candidate_id: $c}) WHERE n:Experience OR n:ResumeBullet OR "
                         "n:ResumeVersion OR n:CareerGoal RETURN count(n)", c=cid) == 2 + 4 + 1 + 1
    with graph.session() as session:
        row = session.run(
            "MATCH (b:ResumeBullet {id: $b}) RETURN b.embedding_id AS e, b.local_id AS l",
            b=bullet_node_id(rv, "b_1"),
        ).single()
        goal = session.run(
            "MATCH (:Candidate {id: $c})-[:PURSUES]->(g:CareerGoal)-[s:SEEKS_DRIVER]->(d) "
            "RETURN g.goal_mode AS mode, g.target_title AS title, collect([d.name, s.priority]) AS drivers",
            c=cid,
        ).single()
    assert row["e"].startswith(f"{rv}#") and row["l"] == "b_1"
    assert goal["mode"] == "outcome_driven" and goal["title"] is None
    assert sorted(goal["drivers"]) == [["IC Longevity", 1], ["Low Burnout", 2]]


def test_reload_is_idempotent_and_drops_removed_bullets(graph, cid):
    load_candidate(graph, profile_with(cid=cid))
    load_candidate(graph, profile_with(cid=cid))
    assert _count(graph, "MATCH (b:ResumeBullet {candidate_id: $c}) RETURN count(b)", c=cid) == 4

    def drop_contoso(d):
        d["experiences"] = d["experiences"][:1]

    report = load_candidate(graph, profile_with(drop_contoso, cid=cid))
    assert report.bullets == 3
    assert _count(graph, "MATCH (b:ResumeBullet {candidate_id: $c}) RETURN count(b)", c=cid) == 3
    assert _count(graph, "MATCH (e:Experience {candidate_id: $c}) RETURN count(e)", c=cid) == 1
    assert "Python" not in verified_skills(graph, cid)


def test_excludes_block_every_route(graph, cid):
    load_candidate(graph, profile_with(cid=cid))
    excl = exclusion_set(graph, cid)
    assert excl.skills == {"PostgreSQL", "FIX Protocol", "Solidity"}
    assert {"Postgres", "PSQL", "FIX"} <= excl.terms

    # 100%: every excluded skill and every alias of it scores 0, whatever the evidence.
    terms = sorted(excl.terms) + [t.lower() for t in excl.terms]
    for m in skill_coverage(graph, cid, terms):
        assert m.status is Coverage.EXCLUDED and m.score == 0.0, m

    held = verified_skills(graph, cid)
    assert not set(held) & excl.skills
    assert {"Sybase", "Java Vert.x", "Kafka"} <= set(held)

    by_name = {m.requirement: m for m in skill_coverage(
        graph, cid, ["Kafka", "AWS Kinesis", "Async Concurrency", "Neo4j", "Low-Latency Messaging", "Cobol"])}
    assert by_name["Kafka"].status is Coverage.DIRECT
    assert by_name["AWS Kinesis"].path == ("Kafka", "AWS Kinesis") and by_name["AWS Kinesis"].score == 0.8
    assert by_name["Async Concurrency"].score == 0.9
    # Sybase -> PostgreSQL -> Neo4j would score 0.85 * 0.65, but PostgreSQL is excluded.
    assert by_name["Neo4j"].status is Coverage.MISSING
    # FIX Protocol -> Low-Latency Messaging is the only route, and FIX is excluded.
    assert by_name["Low-Latency Messaging"].status is Coverage.MISSING
    assert by_name["Cobol"].status is Coverage.UNKNOWN


def test_without_exclusions_the_same_routes_open(graph, cid):
    """Control for the test above: the blocks come from EXCLUDES, not from missing data."""
    load_candidate(graph, profile_with(lambda d: d.update(excludes=[]), cid=cid))
    by_name = {m.requirement: m for m in skill_coverage(graph, cid, ["Neo4j", "PostgreSQL"])}
    assert by_name["PostgreSQL"].path == ("Sybase", "PostgreSQL")
    assert by_name["Neo4j"].path == ("Sybase", "PostgreSQL", "Neo4j")
    assert by_name["Neo4j"].score == pytest.approx(0.85 * 0.65, abs=1e-4)


def test_alias_clash_between_claim_and_exclusion_is_refused(graph, cid):
    def claim_postgres(d):
        d["experiences"][0]["bullets"][0]["skills"].append({"skill": "Postgres"})

    with pytest.raises(ProfileConflict, match="PostgreSQL"):
        load_candidate(graph, profile_with(claim_postgres, cid=cid))
    assert _count(graph, "MATCH (c:Candidate {id: $c}) RETURN count(c)", c=cid) == 0  # nothing written


def test_unknown_references_are_refused(graph, cid):
    with pytest.raises(ProfileConflict, match="unknown certifications: Pilot License"):
        load_candidate(graph, profile_with(lambda d: d["credentials"].append({"name": "Pilot License"}), cid=cid))
    with pytest.raises(ProfileConflict, match="unknown role archetypes"):
        load_candidate(graph, profile_with(
            lambda d: d["goal"]["maps_to"].append({"archetype_id": "ra_nope", "confidence": 0.5, "fit_reason": "x y"}),
            cid=cid))


def test_ids_owned_by_another_candidate_are_refused(graph, cid):
    load_candidate(graph, profile_with(cid=cid))
    other = f"{cid}_other"
    try:
        stolen = profile_with(lambda d: d["resume_version"].update(id=f"rv_{cid}"), cid=other)
        with pytest.raises(ProfileConflict, match="another candidate"):
            load_candidate(graph, stolen)
    finally:
        delete_candidate(graph, other)


def test_inferred_signals_stay_out_of_the_graph_until_confirmed(graph, cid):
    load_candidate(graph, profile_with(lambda d: d.update(excludes=[]), cid=cid))
    buf = InMemorySignalBuffer()
    buf.record(Signal.exclude_skill(cid, "Postgres", evidence="SKIPPED jd_1"))
    buf.record(Signal.seek_driver(cid, "Public Visibility", evidence="SAVED jd_2"))

    # Pending hunches change nothing a verified query sees.
    assert exclusion_set(graph, cid).exclusions == ()
    assert _count(graph, "MATCH (:Candidate {id: $c})-[:PURSUES]->()-[:SEEKS_DRIVER]->(d) RETURN count(d)",
                  c=cid) == 2

    confirm_signal(graph, buf, "exclude_skill:postgres", candidate_id=cid, reason="Candidate confirmed")
    confirm_signal(graph, buf, "seek_driver:public visibility", candidate_id=cid)
    assert buf.pending(cid) == []
    excl = exclusion_set(graph, cid)
    assert excl.skills == {"PostgreSQL"} and excl.exclusions[0].source == "confirmed_signal"
    with graph.session() as session:
        prio = session.run("MATCH (:Candidate {id: $c})-[:PURSUES]->()-[s:SEEKS_DRIVER]->"
                           "(:CareerDriver {name: 'Public Visibility'}) RETURN s.priority", c=cid).single()[0]
    assert prio == 3

    # Reloading the profile file keeps what the candidate confirmed.
    load_candidate(graph, profile_with(lambda d: d.update(excludes=[]), cid=cid))
    assert exclusion_set(graph, cid).skills == {"PostgreSQL"}
    assert skill_coverage(graph, cid, ["PostgreSQL"])[0].status is Coverage.EXCLUDED


def test_confirming_an_exclusion_of_a_demonstrated_skill_is_refused(graph, cid):
    load_candidate(graph, profile_with(cid=cid))
    buf = InMemorySignalBuffer()
    buf.record(Signal.exclude_skill(cid, "Vert.x"))
    with pytest.raises(ProfileConflict, match="demonstrated"):
        confirm_signal(graph, buf, "exclude_skill:vert.x", candidate_id=cid)
    assert buf.get(cid, "exclude_skill:vert.x") is not None  # still pending
    assert "Java Vert.x" not in exclusion_set(graph, cid).skills


def test_delete_candidate_removes_private_nodes(graph, cid):
    load_candidate(graph, profile_with(cid=cid))
    assert delete_candidate(graph, cid) == 1 + 2 + 4 + 1 + 1
    assert _count(graph, "MATCH (n {candidate_id: $c}) RETURN count(n)", c=cid) == 0
    assert seed_counts(graph).canonical_skills == 85  # shared taxonomy untouched


# --- live Redis --------------------------------------------------------------------


def test_redis_buffer_round_trip_and_ttl():
    redis = pytest.importorskip("redis")
    client = redis.Redis.from_url(os.environ.get("REDIS_TEST_URL", "redis://localhost:6379/15"),
                                  socket_connect_timeout=2)
    try:
        client.ping()
    except redis.exceptions.ConnectionError as exc:
        pytest.skip(f"Redis not reachable: {exc}")
    prefix = f"test_signals_{uuid.uuid4().hex[:8]}"
    buf = RedisSignalBuffer(client, prefix=prefix, ttl_seconds=120)
    try:
        buf.record(Signal.exclude_skill("c1", "Solidity", evidence="SKIPPED jd_1"))
        merged = buf.record(Signal.exclude_skill("c1", "SOLIDITY", evidence="SKIPPED jd_2"))
        assert merged.count == 2
        assert [s.kind for s in buf.pending("c1")] == [SignalKind.EXCLUDE_SKILL]
        assert 0 < client.ttl(f"{prefix}:c1") <= 120
        assert buf.discard("c1", merged.key) and buf.pending("c1") == []
    finally:
        for key in client.scan_iter(f"{prefix}:*"):
            client.delete(key)
        client.close()
