"""P2-5: score reports -> warehouse match runs (offline)."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from ats_scorer import JobDescription, score_resume
from ats_scorer.graph import RequirementMatch, SkillGraphReport
from ats_scorer.runs import SCORER_VERSION, best_track, build_match_run
from resume_parser import parse_resume_text

ARCHETYPES = [
    ("Software Engineer", "Backend & Distributed Systems"),
    ("Senior Software Engineer", "Backend & Distributed Systems"),
    ("Registered Nurse (Staff RN)", "Clinical Nursing"),
    ("Senior Technical Program Manager", "Program & Technical Leadership"),
    ("Financial Analyst", "Corporate Finance"),
]
RUN_AT = datetime(2026, 12, 17, 9, 0, tzinfo=UTC)
RESUME = """Alex Doe
Experience
Backend Engineer, Example Co — Remote
Jan 2021 – Present
- Built Python services on PostgreSQL serving 2M requests a day
Skills
Python, PostgreSQL, Docker
"""
JD = JobDescription("Senior Backend Engineer", """Requirements
- Python and PostgreSQL
- Kafka in production
Nice to have
- Terraform
""")


@pytest.mark.parametrize(("title", "track"), [
    ("Senior Backend Engineer", "Backend & Distributed Systems"),
    ("Sr. SWE", "Backend & Distributed Systems"),
    ("RN - Med/Surg", "Clinical Nursing"),
    ("Sr TPM, Payments", "Program & Technical Leadership"),
    ("Financial Analyst II", "Corporate Finance"),
    ("Barista", None),
    ("Engineering Manager", None),
    ("", None),
])
def test_best_track(title, track):
    assert best_track(title, ARCHETYPES) == track


def test_best_track_ties_are_deterministic():
    archetypes = [("Data Engineer", "B"), ("Data Analyst", "A")]
    assert best_track("Data Engineer Analyst", archetypes) == "A"  # tie: alphabetically first title wins
    assert best_track("Data Engineer Analyst", list(reversed(archetypes))) == "A"


def test_best_track_needs_two_shared_words():
    assert best_track("Engineering Manager", [("Nurse Manager", "Clinical Nursing")]) is None
    assert best_track("Senior Nurse Manager", [("Nurse Manager", "Clinical Nursing")]) == "Clinical Nursing"


def test_build_match_run_from_ats_only():
    ats = score_resume(parse_resume_text(RESUME), JD)
    run = build_match_run("cand_x", "p" * 64, ats, job_track="Backend & Distributed Systems", run_at=RUN_AT)
    run.validate()
    coverage = {s.skill_name: (s.is_required, s.coverage) for s in run.skills}
    assert coverage == {"Python": (True, "covered"), "PostgreSQL": (True, "covered"),
                        "Kafka": (True, "missing"), "Terraform": (False, "missing")}
    assert run.match_score == ats.keyword_coverage
    assert run.ats_score == round(ats.ats_score / 100, 4)
    assert (run.required_skill_count, run.missing_skill_count) == (3, 1)
    assert run.scorer_version == SCORER_VERSION


def test_graph_verdict_wins_over_keywords():
    ats = score_resume(parse_resume_text(RESUME), JD)
    graph = SkillGraphReport(candidate_id="cand_x", skill_graph_match_score=0.62, requirements=[
        RequirementMatch(skill="kafka", required=True, status="transfer", score=0.6, path=["RabbitMQ", "Kafka"]),
        RequirementMatch(skill="PostgreSQL", required=True, status="excluded", score=0.0),
        RequirementMatch(skill="Rust", required=False, status="missing", score=0.0),  # not an ATS keyword: ignored
    ])
    run = build_match_run("cand_x", "p" * 64, ats, graph, run_at=RUN_AT)
    coverage = {s.skill_name: s.coverage for s in run.skills}
    assert coverage == {"Python": "covered", "PostgreSQL": "excluded", "Kafka": "transferable",
                        "Terraform": "missing"}
    assert run.match_score == 0.62
    assert run.missing_skill_count == 1  # excluded PostgreSQL counts as a gap
    assert run.job_track is None
