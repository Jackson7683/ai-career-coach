"""P2-4: mcp-ats-scorer. ATS scoring is offline; the Skill-Graph tests need Neo4j
(Docker stack or NEO4J_TEST_URI / _USER / _PASSWORD) and skip without it."""

from __future__ import annotations

import copy
import json
import os
import uuid
from pathlib import Path

import pytest
from ats_scorer import WEIGHTS, JobDescription, score_resume
from ats_scorer.graph import (
    GraphVocabulary,
    RequirementMatch,
    combine,
    extract_graph_skills,
)
from resume_parser import parse_resume_text

SAMPLE = Path(__file__).parents[2] / "resume_parser" / "tests" / "fixtures" / "sample_resume.txt"

JD = JobDescription("Senior Backend Engineer", """About us
We build trading tools for asset managers.

Requirements
- 5+ years of Java or Python
- Experience with Kafka and PostgreSQL
- Kubernetes in production

Nice to have
- Rust
- Terraform
""")


@pytest.fixture(scope="module")
def resume():
    return parse_resume_text(SAMPLE.read_text(encoding="utf-8"))


def test_report_breakdown(resume):
    r = score_resume(resume, JD)
    assert r.keyword_coverage == pytest.approx(4 / 6, abs=1e-4)  # 4 of 5 required (w=1) + 0 of 2 preferred (w=.5)
    assert r.missing_required == ["PostgreSQL"]
    assert r.missing_preferred == ["Rust", "Terraform"]
    assert r.listed_only == ["Kubernetes"]  # in the skills list, no bullet shows it
    assert r.section_alignment == 1.0
    assert [c.name for c in r.formatting_checks if not c.passed] == ["bullets_per_role"]
    assert r.weak_bullets == ["b_6"] and r.unquantified_bullets == ["b_6"]
    expected = 100 * (WEIGHTS["keyword_coverage"] * r.keyword_coverage + WEIGHTS["section_alignment"] * 1.0
                      + WEIGHTS["formatting"] * r.formatting + WEIGHTS["impact_density"] * r.impact_density)
    assert r.ats_score == round(expected, 1)


def test_scores_are_deterministic(resume):
    assert score_resume(resume, JD).model_dump() == score_resume(resume, JD).model_dump()


def test_adding_the_missing_skill_raises_coverage():
    text = SAMPLE.read_text(encoding="utf-8").replace(
        "- Responsible for code reviews", "- Tuned PostgreSQL queries, cutting p95 latency by 40%.")
    better = score_resume(parse_resume_text(text), JD)
    assert better.missing_required == []
    assert better.weak_bullets == []
    assert better.ats_score > score_resume(parse_resume_text(SAMPLE.read_text(encoding="utf-8")), JD).ats_score


def test_section_problems_are_reported():
    text = "Barista | Blue Bottle Coffee\n- Served customers.\n"
    r = score_resume(parse_resume_text(text), JobDescription("Store Manager", "Requirements: customer service"))
    failed = {c.name for c in r.section_checks if not c.passed}
    assert {"experience_section", "education_section", "skills_section", "roles_dated", "contact_email",
            "title_alignment"} <= failed
    assert r.ats_score < 50


def test_jd_without_known_skills_has_full_coverage_and_a_note(resume):
    r = score_resume(resume, JobDescription("Engineer", "Join our friendly team."))
    assert r.keyword_coverage == 1.0 and r.notes


def test_graph_vocabulary_matching_is_alias_and_case_aware():
    vocab = GraphVocabulary({"PostgreSQL": "PostgreSQL", "Postgres": "PostgreSQL", "FIX": "FIX Protocol",
                             "FIX Protocol": "FIX Protocol", "Solidity": "Solidity", "Kafka": "Kafka",
                             "AWS": "Amazon Web Services", "AWS Kinesis": "AWS Kinesis"})
    jd = JobDescription("Engineer", "Requirements\n- postgres and Kafka\n- Fix bugs quickly\n- AWS Kinesis\n"
                                    "Nice to have\n- Solidity\n- FIX")
    assert [(s.skill, s.required) for s in extract_graph_skills(jd, vocab)] == [
        ("AWS Kinesis", True), ("FIX Protocol", False), ("Kafka", True), ("PostgreSQL", True), ("Solidity", False)]


def test_combine_weights_required_over_preferred():
    reqs = [RequirementMatch(skill="A", required=True, status="direct", score=1.0),
            RequirementMatch(skill="B", required=True, status="excluded", score=0.0),
            RequirementMatch(skill="C", required=False, status="transfer", score=0.8)]
    assert combine(reqs) == round((1 + 0 + 0.5 * 0.8) / 2.5, 4)
    assert combine([]) == 0.0


def test_mcp_score_resume_tool(resume):
    from ats_scorer.server import score_resume_tool

    out = score_resume_tool(JD.title, JD.text, resume=resume.model_dump(mode="json"))
    assert out == score_resume(resume, JD).model_dump(mode="json")
    assert score_resume_tool(JD.title, JD.text, resume_text=SAMPLE.read_text(encoding="utf-8"))["ats_score"] \
        == out["ats_score"]
    with pytest.raises(ValueError):
        score_resume_tool(JD.title, JD.text)


# --- live Neo4j: Skill-Graph match --------------------------------------------------


@pytest.fixture(scope="module")
def graph():
    neo4j = pytest.importorskip("neo4j")
    from api.graph import apply_schema, apply_seed

    uri = os.environ.get("NEO4J_TEST_URI", "bolt://localhost:7687")
    auth = (os.environ.get("NEO4J_TEST_USER", "neo4j"), os.environ.get("NEO4J_TEST_PASSWORD", "neo4j_local_pw"))
    driver = neo4j.GraphDatabase.driver(uri, auth=auth, connection_timeout=3)
    try:
        driver.verify_connectivity()
    except Exception as exc:  # noqa: BLE001
        driver.close()
        pytest.skip(f"Neo4j not reachable at {uri}: {exc}")
    apply_schema(driver)
    apply_seed(driver)
    yield driver
    driver.close()


@pytest.fixture
def candidate(graph):
    from api.graph import (
        EXAMPLE_PROFILE_PATH,
        CandidateProfile,
        delete_candidate,
        load_candidate,
    )

    cid = f"cand_ats_{uuid.uuid4().hex[:10]}"
    data = copy.deepcopy(json.loads(EXAMPLE_PROFILE_PATH.read_text(encoding="utf-8")))
    data["candidate"]["id"] = cid
    data["resume_version"]["id"] = f"rv_{cid}"
    data["goal"]["id"] = f"goal_{cid}"
    load_candidate(graph, CandidateProfile.model_validate(data))
    yield cid
    delete_candidate(graph, cid)


def test_skill_graph_match_blocks_excluded_and_counts_transfers(graph, candidate, resume):
    from ats_scorer.graph import skill_graph_match

    jd = JobDescription("Staff Engineer", "Requirements\n- Kafka\n- AWS Kinesis\n- Postgres\n- FIX\n"
                                          "Nice to have\n- Solidity\n- Neo4j")
    r = skill_graph_match(graph, candidate, jd, resume=resume)
    by = {m.skill: m for m in r.requirements}
    assert by["Kafka"].status == "direct" and by["Kafka"].score == 1.0
    assert by["AWS Kinesis"].status == "transfer" and by["AWS Kinesis"].path == ["Kafka", "AWS Kinesis"]
    for skill in ("PostgreSQL", "FIX Protocol", "Solidity"):
        assert by[skill].status == "excluded" and by[skill].score == 0.0
    assert by["Neo4j"].status == "missing"  # the Sybase -> PostgreSQL -> Neo4j route is blocked
    assert sorted(r.excluded_required) == ["FIX Protocol", "PostgreSQL", "Solidity"]
    # required: Kafka 1, Kinesis .8, PostgreSQL 0, FIX 0; preferred: Solidity 0, Neo4j 0
    assert r.skill_graph_match_score == round(1.8 / 5.0, 4)
    assert r.excluded_mentions == []  # the sample resume names none of them
    assert skill_graph_match(graph, candidate, jd, resume=resume) == r  # deterministic


def test_resume_naming_an_excluded_skill_is_flagged(graph, candidate):
    from ats_scorer.graph import skill_graph_match

    claims = parse_resume_text("EXPERIENCE\nAcme | Engineer | 2020 - 2022\n"
                               "- Wrote Solidity contracts and tuned Postgres indexes for 2M users.\n")
    r = skill_graph_match(graph, candidate, JobDescription("Engineer", "Kafka"), resume=claims)
    assert r.excluded_mentions == ["PostgreSQL", "Solidity"]


def test_labelled_skill_list_counts_as_skills_section():
    text = (SAMPLE.parent / "date_first_resume.txt").read_text(encoding="utf-8")
    report = score_resume(parse_resume_text(text), JD)
    check = next(c for c in report.section_checks if c.name == "skills_section")
    assert check.passed and check.detail == "labelled skill list in another section"
    assert "standard_headings" in {c.name for c in report.section_checks if c.passed}
