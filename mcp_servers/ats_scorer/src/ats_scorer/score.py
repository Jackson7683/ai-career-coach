"""Deterministic ATS score for one parsed resume against one job description (P2-4).

No model calls: the same resume and JD always give the same numbers. Four parts, each 0..1:

* keyword coverage: JD skills (the ingestion pipeline's seed vocabulary, `extract_skills`)
  found anywhere an ATS indexes the resume. Required skills weigh 1, "nice to have" 0.5.
* section alignment: standard headings, dated roles with title and company, reverse
  chronology, contact details, JD title vs. recent titles.
* formatting: text extractable, length, no tables, page count, bullet counts and lengths.
* impact density: share of bullets with a number, %, $ or other measurable result.

`ats_score` (0-100) = 100 x (0.50 coverage + 0.25 sections + 0.15 formatting + 0.10 impact).
The Skill-Graph match score (verified evidence, transfers, EXCLUDES) is separate:
`ats_scorer.graph.skill_graph_match`.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

from pipelines.transform.enrich import extract_skills, match_skills
from pipelines.transform.models import JobPosting, JobSource
from pydantic import BaseModel, Field
from resume_parser import ParsedResume, Section

WEIGHTS = {"keyword_coverage": 0.50, "section_alignment": 0.25, "formatting": 0.15, "impact_density": 0.10}
REQUIRED_WEIGHT = 1.0
PREFERRED_WEIGHT = 0.5

_QUANT_RE = re.compile(r"\d|%|\$|€|£|\b(?:one|two|three|four|five|six|seven|eight|nine|ten|dozens?|hundreds?|"
                       r"thousands?|millions?|billions?|double[ds]?|tripled?|halved)\b", re.IGNORECASE)
_WEAK_START_RE = re.compile(r"^(?:responsible for|duties included|helped|assisted (?:with|in)|worked on|"
                            r"involved in|participated in|tasked with|in charge of)\b", re.IGNORECASE)
_TITLE_STOP = {"and", "of", "the", "for", "a", "an", "to", "in", "at", "i", "ii", "iii", "iv", "-", "&", "/"}


class Check(BaseModel):
    name: str
    passed: bool
    detail: str = ""


class KeywordHit(BaseModel):
    skill: str
    required: bool
    found: bool
    in_bullets: bool  # evidenced by an accomplishment, not only listed
    resume_mentions: int = 0


class AtsReport(BaseModel):
    ats_score: float  # 0-100
    keyword_coverage: float
    section_alignment: float
    formatting: float
    impact_density: float
    keywords: list[KeywordHit] = Field(default_factory=list)
    missing_required: list[str] = Field(default_factory=list)
    missing_preferred: list[str] = Field(default_factory=list)
    listed_only: list[str] = Field(default_factory=list)  # found, but only in the skills list
    section_checks: list[Check] = Field(default_factory=list)
    formatting_checks: list[Check] = Field(default_factory=list)
    weak_bullets: list[str] = Field(default_factory=list)  # bullet ids that start "Responsible for ..."
    unquantified_bullets: list[str] = Field(default_factory=list)
    notes: list[str] = Field(default_factory=list)


@dataclass(frozen=True)
class JobDescription:
    title: str
    text: str

    def as_posting(self) -> JobPosting:
        return JobPosting(source=JobSource.MANUAL_TEXT, source_job_id="ats-scorer", title=self.title,
                          description_text=self.text)


def _posting(jd: JobPosting | JobDescription) -> JobPosting:
    return jd if isinstance(jd, JobPosting) else jd.as_posting()


def _ratio(checks: list[Check]) -> float:
    return round(sum(c.passed for c in checks) / len(checks), 4) if checks else 0.0


def keyword_coverage(resume: ParsedResume, jd: JobPosting | JobDescription) -> tuple[float, list[KeywordHit]]:
    wanted = extract_skills(_posting(jd))
    everywhere = match_skills(resume.all_text())
    in_bullets = match_skills("\n".join(b.text for b in resume.bullets))
    hits = [
        KeywordHit(skill=s.name, required=s.is_required, found=s.name in everywhere,
                   in_bullets=s.name in in_bullets, resume_mentions=everywhere.get(s.name, 0))
        for s in wanted
    ]
    total = sum(REQUIRED_WEIGHT if h.required else PREFERRED_WEIGHT for h in hits)
    got = sum(REQUIRED_WEIGHT if h.required else PREFERRED_WEIGHT for h in hits if h.found)
    return (round(got / total, 4) if total else 1.0), hits


def _title_tokens(title: str) -> set[str]:
    words = re.findall(r"[a-z0-9+#]+", title.lower())
    aliases = {"sr": "senior", "jr": "junior", "eng": "engineer", "engineering": "engineer", "mgr": "manager",
               "swe": "engineer", "dev": "developer"}
    return {aliases.get(w, w) for w in words if w not in _TITLE_STOP}


def section_checks(resume: ParsedResume, jd: JobPosting | JobDescription) -> list[Check]:
    exps = resume.experiences
    starts = [e.start_date for e in exps if e.start_date]
    jd_title = _title_tokens(_posting(jd).title)
    recent = [_title_tokens(e.role or "") for e in exps[:2]]
    best_overlap = max((len(jd_title & r) / len(jd_title) for r in recent), default=0.0) if jd_title else 0.0
    checks = [
        Check(name="experience_section", passed=Section.EXPERIENCE in resume.sections),
        Check(name="education_section", passed=Section.EDUCATION in resume.sections),
        Check(name="skills_section", passed=Section.SKILLS in resume.sections or bool(resume.skills_listed),
              detail="" if Section.SKILLS in resume.sections else
              ("labelled skill list in another section" if resume.skills_listed else "")),
        Check(name="standard_headings", passed=not resume.unrecognized_headings,
              detail=", ".join(resume.unrecognized_headings)),
        Check(name="roles_dated", passed=bool(exps) and all(e.start_date for e in exps),
              detail=f"{sum(e.start_date is None for e in exps)} undated"),
        Check(name="roles_have_title_and_company",
              passed=bool(exps) and all(e.role and e.company for e in exps)),
        Check(name="reverse_chronological", passed=starts == sorted(starts, reverse=True)),
        Check(name="contact_email", passed=resume.contact.has_email),
        Check(name="contact_phone", passed=resume.contact.has_phone),
        Check(name="title_alignment", passed=best_overlap >= 0.5,
              detail=f"{best_overlap:.0%} of the JD title's words in a recent title"),
    ]
    return checks


def formatting_checks(resume: ParsedResume) -> list[Check]:
    bullets = resume.bullets
    per_role = [len(e.bullets) for e in resume.experiences]
    long_bullets = [b.id for b in bullets if len(b.text) > 300]
    return [
        Check(name="text_extractable", passed=resume.word_count >= 150, detail=f"{resume.word_count} words"),
        Check(name="length", passed=150 <= resume.word_count <= 1200, detail=f"{resume.word_count} words"),
        Check(name="no_tables", passed=not resume.has_tables),
        Check(name="page_count", passed=resume.pages is None or resume.pages <= 2, detail=f"{resume.pages} pages"),
        Check(name="bullets_per_role", passed=bool(per_role) and all(2 <= n <= 8 for n in per_role[:3]),
              detail=f"recent roles: {per_role[:3]}"),
        Check(name="bullet_length", passed=not long_bullets, detail=", ".join(long_bullets)),
        Check(name="parse_confidence", passed=resume.confidence >= 0.8, detail=f"{resume.confidence:.2f}"),
    ]


def impact_density(resume: ParsedResume) -> tuple[float, list[str], list[str]]:
    bullets = resume.bullets
    unquantified = [b.id for b in bullets if not _QUANT_RE.search(b.text)]
    weak = [b.id for b in bullets if _WEAK_START_RE.search(b.text)]
    if not bullets:
        return 0.0, [], []
    score = (len(bullets) - len(unquantified)) / len(bullets)
    return round(score, 4), weak, unquantified


def score_resume(resume: ParsedResume, jd: JobPosting | JobDescription) -> AtsReport:
    coverage, hits = keyword_coverage(resume, jd)
    sections = section_checks(resume, jd)
    fmt = formatting_checks(resume)
    impact, weak, unquantified = impact_density(resume)
    parts = {"keyword_coverage": coverage, "section_alignment": _ratio(sections),
             "formatting": _ratio(fmt), "impact_density": impact}
    total = round(100 * sum(WEIGHTS[k] * v for k, v in parts.items()), 1)
    notes = []
    if not hits:
        notes.append("no skills from the seed vocabulary found in the job description; keyword coverage set to 1")
    return AtsReport(
        ats_score=total, **parts, keywords=hits,
        missing_required=[h.skill for h in hits if h.required and not h.found],
        missing_preferred=[h.skill for h in hits if not h.required and not h.found],
        listed_only=[h.skill for h in hits if h.found and not h.in_bullets],
        section_checks=sections, formatting_checks=fmt, weak_bullets=weak,
        unquantified_bullets=unquantified, notes=notes,
    )
