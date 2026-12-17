"""P2-4: mcp-resume-parser. All offline; PDF and DOCX files are built in memory (conftest)."""

from __future__ import annotations

import base64
import io
import json
import zipfile
from datetime import date

import pytest
from resume_parser import (
    FileKind,
    Section,
    UnsupportedFile,
    extract_text,
    parse_resume,
    parse_resume_text,
    to_profile,
)
from resume_parser.parse import heading_of

from .conftest import date_first_text, make_docx, make_pdf, sample_text


def test_sample_text_structure():
    r = parse_resume_text(sample_text(), as_of=date(2026, 12, 1))
    assert r.sections == [Section.SUMMARY, Section.EXPERIENCE, Section.EDUCATION, Section.SKILLS,
                          Section.CERTIFICATIONS]
    assert [(e.role, e.company) for e in r.experiences] == [
        ("VP Engineering", "Northwind Capital"),
        ("Senior Software Engineer", "Contoso Health"),
        ("Software Engineer", "Fabrikam Logistics"),
    ]
    first, second, third = r.experiences
    assert (first.start_date, first.is_current, first.tenure_months) == (date(2020, 1, 1), True, 84)
    assert first.location == "New York, NY" and second.location == "Boston, MA"
    assert (second.start_date, second.end_date, second.tenure_months) == (date(2016, 3, 1), date(2019, 12, 1), 46)
    assert (third.start_date, third.end_date) == (date(2013, 6, 1), date(2016, 2, 1))
    assert [b.id for b in r.bullets] == [f"b_{i}" for i in range(1, 8)]
    # wrapped PDF-style lines are joined back into their bullet
    assert first.bullets[0].text.endswith("p99 under 2 ms across three exchanges.")
    assert "Kafka" in first.bullets[1].skills and "Python" in second.bullets[0].skills
    assert r.education[0].degree == "B.S. Computer Science"
    assert r.education[0].institution == "State University of New York"
    assert r.skills_listed[:4] == ["Java", "Python", "Go", "SQL"] and "Kubernetes" in r.skills_listed
    assert r.certifications == ["AWS Solutions Architect – Associate (2021)"]
    assert r.warnings == [] and r.confidence == 1.0


def test_date_first_layout():
    r = parse_resume_text(date_first_text(), as_of=date(2026, 12, 1))
    assert r.sections == [Section.SUMMARY, Section.EXPERIENCE, Section.EDUCATION, Section.OTHER]
    assert r.unrecognized_headings == []  # "ADDITIONAL" is a known heading
    assert [(e.role, e.company) for e in r.experiences] == [
        ("Vice President", "Northwind Capital"),
        ("Associate", "Northwind Capital"),
        ("Software Engineer", "Fabrikam Staffing Inc."),
        ("Software Engineer / Program Analyst", "Tailspin Consulting Inc."),
    ]
    vp, assoc, fabrikam, tailspin = r.experiences
    # "Till date" is a current job
    assert (vp.start_date, vp.end_date, vp.is_current, vp.tenure_months) == (date(2023, 1, 1), None, True, 48)
    # the last line of a wrapped bullet stays with its bullet, not the next job's header
    assert vp.bullets[-1].text.endswith("technical roadmaps for the pricing platform.")
    assert len(vp.bullets) == 3 and len(assoc.bullets) == 2
    assert (assoc.start_date, assoc.end_date) == (date(2019, 3, 1), date(2023, 12, 1))
    # company glued to a right-aligned location
    assert fabrikam.location == "Boston, MA" and fabrikam.clients == ["Contoso Air (contract)"]
    # a second "Client:" line under the same employer is not a new job
    assert tailspin.clients == ["Woodgrove Bank (contract)", "Litware Health (contract)"]
    assert len(tailspin.bullets) == 3
    assert [(e.institution, e.degree, e.end_date) for e in r.education] == [
        ("Example Tech Springfield", "MS, Computer Science", date(2014, 12, 1)),
        ("Example Institute of Technology Shanghai", "BS, Electrical Engineering", date(2012, 6, 1)),
    ]
    # labelled skill lines in the summary are skills, the prose stays summary
    assert r.skills_listed[:4] == ["Java", "Spring Boot", "Vert.x", "Python"]
    assert {"AWS", "EKS", "LangChain"} <= set(r.skills_listed)
    assert r.summary.startswith("9 years' experience") and "Technologies" not in r.summary
    assert r.certifications == ["AWS Certified Solutions Architect – Associate"]
    assert r.warnings == [] and r.confidence == 1.0


def test_date_first_draft_profile_keeps_clients():
    r = parse_resume_text(date_first_text(), as_of=date(2026, 12, 1))
    draft = to_profile(r, candidate_id="cand_df", resume_version_id="rv_df")
    companies = [e["company"] for e in draft["experiences"]]
    assert companies[2] == "Fabrikam Staffing Inc. (client: Contoso Air (contract))"
    assert companies[3].startswith("Tailspin Consulting Inc. (clients: Woodgrove Bank")


@pytest.mark.parametrize("line,present", [
    ("2020 – Till date Acme Corp", True), ("2020 to date Acme Corp", True), ("2020 - Present", True),
    ("2020 - Up to now", True), ("2020 – 2022 Acme Corp", False),
])
def test_present_spellings(line, present):
    r = parse_resume_text(f"EXPERIENCE\n{line}\n Analyst\n- Delivered quarterly forecasts for 12 units.\n")
    assert r.experiences[0].is_current is present


def test_contact_details_never_leave_the_parser():
    r = parse_resume_text(sample_text())
    assert (r.contact.has_email, r.contact.has_phone, r.contact.has_link) == (True, True, True)
    dumped = json.dumps(r.model_dump(mode="json"))
    for secret in ("alex.rivera@example.com", "010-0199", "linkedin.com/in", "ALEX RIVERA"):
        assert secret not in dumped


def test_output_is_deterministic_without_as_of():
    a = parse_resume_text(sample_text()).model_dump(mode="json")
    b = parse_resume_text(sample_text()).model_dump(mode="json")
    assert a == b
    assert a["experiences"][0]["tenure_months"] is None  # current job: no clock read without as_of


@pytest.mark.parametrize("line,section,is_heading", [
    ("PROFESSIONAL EXPERIENCE", Section.EXPERIENCE, True),
    ("Work History:", Section.EXPERIENCE, True),
    ("Licenses & Certifications", Section.CERTIFICATIONS, True),
    ("Technical Skills", Section.SKILLS, True),
    ("PUBLICATIONS", Section.OTHER, True),
    ("MY JOURNEY", None, True),
    ("• Led the migration", None, False),
    ("VP Engineering   Jan 2020 – Present", None, False),
    ("Built a platform for clinicians in three hospitals", None, False),
])
def test_heading_detection(line, section, is_heading):
    assert heading_of(line) == (section, is_heading)


@pytest.mark.parametrize("header,role,company,start,end,current", [
    ("Acme Corp — Staff Engineer — 2019 - 2023", "Staff Engineer", "Acme Corp", date(2019, 1, 1), date(2023, 12, 1), False),
    ("Charge Nurse, Mercy General Hospital | Sept 2018 to Present", "Charge Nurse", "Mercy General Hospital",
     date(2018, 9, 1), None, True),
    ("Financial Analyst at Globex    2021-03 – 2024-06", "Financial Analyst", "Globex", date(2021, 3, 1),
     date(2024, 6, 1), False),
])
def test_header_formats(header, role, company, start, end, current):
    r = parse_resume_text(f"EXPERIENCE\n{header}\n- Delivered quarterly forecasts for 12 business units.\n")
    exp = r.experiences[0]
    assert (exp.role, exp.company, exp.start_date, exp.end_date, exp.is_current) == (role, company, start, end, current)


def test_resume_without_headings_is_read_as_experience():
    r = parse_resume_text("Barista, Blue Bottle Coffee | 2020 - 2022\n- Served 300 customers per shift.\n")
    assert r.experiences[0].company == "Blue Bottle Coffee"
    assert r.experiences[0].bullets[0].text == "Served 300 customers per shift."
    assert any("no experience heading" in w for w in r.warnings)


def test_bullets_before_any_header_are_kept_and_flagged():
    r = parse_resume_text("EXPERIENCE\n- Orphan bullet with no job above it.\nAcme | Analyst | 2020 - 2021\n"
                          "- Built dashboards for the sales team.\n")
    assert r.experiences[0].header == "(no job header found)"
    assert r.experiences[1].company == "Acme"
    assert any("before any job header" in w for w in r.warnings)
    assert r.confidence < 1.0


def test_pdf_round_trip():
    pdf = make_pdf(sample_text().splitlines())
    doc = extract_text(pdf, "resume.pdf")
    assert doc.kind is FileKind.PDF and doc.pages == 1
    r = parse_resume(pdf, "resume.pdf")
    assert [e.company for e in r.experiences] == ["Northwind Capital", "Contoso Health", "Fabrikam Logistics"]
    assert len(r.bullets) == 7


def test_docx_lists_become_bullets_and_tables_are_flagged():
    docx = make_docx([
        ("EXPERIENCE", "Heading1"),
        ("Registered Nurse, St. Mary Medical Center | Jun 2019 – Present", None),
        ("Managed care for 5 ICU patients per shift using Epic.", "ListBullet"),
        ("Cut medication errors by 30% with a barcode scanning rollout.", "numbered"),
        ("EDUCATION", "Heading1"),
        ("BSN, University of Michigan, 2019", None),
    ], table=True)
    r = parse_resume(docx, "cv.docx")
    assert r.source_kind is FileKind.DOCX and r.has_tables
    exp = r.experiences[0]
    assert (exp.role, exp.company) == ("Registered Nurse", "St. Mary Medical Center")
    assert [b.text[:7] for b in exp.bullets] == ["Managed", "Cut med"]
    assert r.education[0].degree == "BSN"
    assert any("tables" in w for w in r.warnings)


@pytest.mark.parametrize("data,name,match", [
    (b"", "x.pdf", "empty"),
    (b"\xd0\xcf\x11\xe0legacy", "old.doc", "legacy"),
    (b"%PDF-1.4 garbage", "x.pdf", "unreadable PDF"),
    (b"not a pdf at all", "x.pdf", "not a valid PDF"),
    (b"\xff\xfe\x00binary", None, "unrecognized"),
])
def test_unsupported_files(data, name, match):
    with pytest.raises(UnsupportedFile, match=match):
        extract_text(data, name)


def test_docx_with_entity_declarations_is_refused():
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("word/document.xml", '<?xml version="1.0"?><!DOCTYPE x [<!ENTITY a "aaaa">]><x>&a;</x>')
    with pytest.raises(UnsupportedFile, match="DTD"):
        extract_text(buf.getvalue(), "evil.docx")


def test_draft_profile_validates_against_the_p2_3_format():
    from api.graph import CandidateProfile

    r = parse_resume_text(sample_text(), as_of=date(2026, 12, 1))
    draft = to_profile(r, candidate_id="cand_draft", resume_version_id="rv_draft_v1", version_tag="v1")
    profile = CandidateProfile.model_validate(draft)
    assert len(profile.experiences) == 3 and len(profile.bullets) == 7
    assert profile.experiences[0].end_date is None
    assert draft["_skills_listed"] == r.skills_listed and draft["_education"][0]["degree"] == "B.S. Computer Science"
    assert {c.skill for c in profile.experiences[0].bullets[1].skills} == {"Kafka"}


def test_mcp_tools():
    from resume_parser.server import parse_resume_tool, resume_to_profile_tool

    payload = base64.b64encode(sample_text().encode()).decode()
    out = parse_resume_tool(payload, "resume.txt", as_of="2026-12-01")
    assert out["experiences"][0]["tenure_months"] == 84
    draft = resume_to_profile_tool(payload, "cand_x", "rv_x", filename="resume.txt")
    assert draft["candidate"] == {"id": "cand_x"}
    with pytest.raises(ValueError, match="base64"):
        parse_resume_tool("***", "resume.txt")
