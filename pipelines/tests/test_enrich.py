import pytest

from pipelines.transform import JobPosting, JobSource, WorkplaceType
from pipelines.transform.enrich import (
    INDUSTRY_SECTORS, Seniority, WorkMode, enrich_posting, extract_skills, infer_industry, infer_seniority,
    infer_work_mode, load_skill_seed,
)


def _p(title="Software Engineer", desc="Build things.", **kw) -> JobPosting:
    return JobPosting(source=JobSource.GREENHOUSE, source_job_id="1", company=kw.pop("company", "Acme"),
                      title=title, description_text=desc, **kw)


@pytest.mark.parametrize("wt, expected", [
    (WorkplaceType.REMOTE, WorkMode.REMOTE),
    (WorkplaceType.HYBRID, WorkMode.HYBRID),
    (WorkplaceType.ONSITE, WorkMode.ONSITE),
])
def test_work_mode_uses_ats_field(wt, expected):
    assert infer_work_mode(_p(desc="We are remote-first.", workplace_type=wt)) == expected


@pytest.mark.parametrize("kw, expected", [
    ({"location": "Remote - US"}, WorkMode.REMOTE),
    ({"location": "New York (Hybrid)"}, WorkMode.HYBRID),
    ({"desc": "This role is hybrid, 3 days a week in our Austin office."}, WorkMode.HYBRID),
    ({"desc": "You can work from home anywhere in Canada."}, WorkMode.REMOTE),
    ({"desc": "This is not a remote role; on-site in Denver."}, WorkMode.ONSITE),
    ({"desc": "Join our nursing team at the downtown hospital."}, WorkMode.ONSITE),
])
def test_work_mode_inferred(kw, expected):
    assert infer_work_mode(_p(**kw)) == expected


@pytest.mark.parametrize("title, expected", [
    ("Software Engineering Intern, Summer 2027", Seniority.INTERN),
    ("Junior Data Analyst", Seniority.ENTRY),
    ("Software Engineer I", Seniority.ENTRY),
    ("Software Engineer II", Seniority.MID),
    ("Senior Backend Engineer", Seniority.SENIOR),
    ("Sr. Accountant", Seniority.SENIOR),
    ("Senior / Staff Fullstack Engineer", Seniority.SENIOR),
    ("Staff Software Engineer", Seniority.LEAD),
    ("Senior Staff Engineer", Seniority.LEAD),
    ("Principal Product Designer", Seniority.LEAD),
    ("Engineering Manager, Payments", Seniority.MANAGER),
    ("Nurse Manager - ICU", Seniority.MANAGER),
    ("Senior Product Manager", Seniority.SENIOR),
    ("Director of Finance", Seniority.DIRECTOR),
    ("Head of Data", Seniority.DIRECTOR),
    ("VP, Engineering", Seniority.EXECUTIVE),
    ("Chief Financial Officer", Seniority.EXECUTIVE),
    ("CTO", Seniority.EXECUTIVE),
])
def test_seniority_from_title(title, expected):
    assert infer_seniority(_p(title=title)) == expected


@pytest.mark.parametrize("desc, expected", [
    ("1+ years of experience in retail.", Seniority.ENTRY),
    ("3-5 years of relevant experience.", Seniority.MID),
    ("8+ years of sales experience; 10 years of experience preferred.", Seniority.SENIOR),
    ("No experience requirement.", Seniority.MID),
])
def test_seniority_from_years(desc, expected):
    assert infer_seniority(_p(title="Account Executive", desc=desc)) == expected


def test_industry_keywords_and_override():
    nurse = _p(title="Registered Nurse", desc="Provide patient care in our hospital clinic.", company="Mercy")
    assert infer_industry(nurse) == "healthcare"
    teacher = _p(title="Math Teacher", desc="Teach students in grades 6-8 at our school.", company="Oak")
    assert infer_industry(teacher) == "education"
    assert infer_industry(_p(title="Clerk", desc="Answer phones.")) == "other"
    assert infer_industry(nurse, sector_override="government") == "government"
    assert set(INDUSTRY_SECTORS) >= {"technology", "finance", "healthcare", "other"}


def test_skills_whole_words_and_aliases():
    desc = "We use Python, Postgres, React.js and C++ on AWS. Experience with k8s is useful."
    names = {s.name for s in extract_skills(_p(desc=desc))}
    assert {"Python", "PostgreSQL", "React", "C++", "AWS", "Kubernetes"} <= names
    assert "C#" not in names and "Java" not in names  # no substring hits (JavaScript isn't Java)


def test_skills_short_terms_are_case_sensitive():
    names = {s.name for s in extract_skills(_p(desc="We fix bugs fast and excel at rust removal."))}
    assert "FIX protocol" not in names and "Rust" not in names and "Excel" not in names
    names = {s.name for s in extract_skills(_p(desc="FIX connectivity, Rust services, Excel models."))}
    assert {"FIX protocol", "Rust", "Excel"} <= names


def test_skills_nice_to_have_are_not_required():
    desc = "Requirements\n- Python\n- SQL\n\nNice to have\n- Kafka\n- Python at scale"
    skills = {s.name: s for s in extract_skills(_p(title="Data Engineer", desc=desc))}
    assert skills["Python"].is_required and skills["Python"].mention_count == 2
    assert skills["SQL"].is_required
    assert not skills["Kafka"].is_required


def test_seed_names_are_unique():
    names = [s.name.lower() for s in load_skill_seed()]
    assert len(names) == len(set(names))


def test_enrich_posting_bundles_everything():
    e = enrich_posting(_p(title="Senior Python Engineer", desc="Remote. Python and Django.", company="Acme"))
    assert (e.work_mode, e.seniority_level, e.industry_sector) == (WorkMode.REMOTE, Seniority.SENIOR, "other")
    assert [s.name for s in e.skills] == ["Django", "Python"]
