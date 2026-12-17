"""P2-6: golden dataset plumbing (selection, cache lookup, clause ids). Made-up postings only."""

from __future__ import annotations

from evals.golden import (
    SelectionEntry,
    clauses,
    load_posting,
    load_selection,
    pick,
    pointer,
    save_posting,
)
from pipelines.transform import JobPosting, JobSource

DESC = "About us\nWe make things.\nRequirements\n- 3+ years of SQL reporting\n- Excellent written communication\n"


def _p(job_id: str, title: str, desc: str = DESC) -> JobPosting:
    return JobPosting(source=JobSource.GREENHOUSE, source_job_id=job_id, board="acme", company="Acme",
                      title=title, description_text=desc)


def test_selection_file_targets_30():
    target, entries, reserve = load_selection()
    assert target == 30 and sum(e.count for e in entries) == 30 and reserve
    assert len({e.sector for e in entries}) >= 8  # tech and general-public sectors


def test_pick_order_filters_and_requisition_dedup():
    entry = SelectionEntry("greenhouse", "acme", "finance", 2, ("analyst",), ("bilingual",))
    postings = [_p("30", "Data Analyst"), _p("12", "Bilingual Analyst"), _p("20", "Data Analyst"),
                _p("25", "Engineer"), _p("40", "Risk Analyst", desc=" "), _p("50", "Senior Analyst")]
    taken: set[tuple[str, str]] = set()
    got = [p.source_job_id for p in pick(entry, postings, taken)]
    assert got == ["20", "50"]  # 30 repeats 20's title, 12 is excluded, 40 has no text


def test_cache_wins_over_sample_and_clause_ids(tmp_path):
    cache, samples = tmp_path / "cache", tmp_path / "samples"
    save_posting(_p("1", "Data Analyst"), samples / "jd01.json")
    assert load_posting("jd01", cache=cache, samples=samples).title == "Data Analyst"
    save_posting(_p("1", "Data Analyst II"), cache / "jd01.json")
    posting = load_posting("jd01", cache=cache, samples=samples)
    assert posting.title == "Data Analyst II"
    assert load_posting("jd02", cache=cache, samples=samples) is None
    ids = [c.chunk_id for c in clauses("jd01", posting)]
    assert len(ids) == 2 and all(i.startswith("jd01#") for i in ids)
    assert ids == [c.chunk_id for c in clauses("jd01", _p("1", "Other title"))]  # ids depend on text only
    ptr = pointer("jd01", posting, "finance")
    assert ptr["job_id"] == "1" and len(ptr["description_sha256"]) == 64
