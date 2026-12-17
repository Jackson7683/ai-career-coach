"""P2-6: golden dataset plumbing (selection, cache lookup, clause ids). Made-up postings only."""

from __future__ import annotations

from evals.golden import (
    SelectionEntry,
    clauses,
    load_extension,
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


def test_extension_adds_70_across_all_sectors():
    target, entries, reserve = load_extension()
    _, first, _ = load_selection()
    assert target == 100 and sum(e.count for e in entries) == 70 and reserve
    assert {e.sector for e in entries} == {e.sector for e in first}  # every sector grows


def test_pick_order_filters_and_requisition_dedup():
    entry = SelectionEntry("greenhouse", "acme", "finance", 2, ("analyst",), ("bilingual",))
    postings = [_p("30", "Data Analyst"), _p("12", "Bilingual Analyst"), _p("20", "Data Analyst"),
                _p("25", "Engineer"), _p("40", "Risk Analyst", desc=" "), _p("50", "Senior Analyst")]
    taken: set[tuple[str, str]] = set()
    got = [p.source_job_id for p in pick(entry, postings, taken)]
    assert got == ["20", "50"]  # 30 repeats 20's title, 12 is excluded, 40 has no text

    # the extension pass skips postings and titles the first batch already holds
    titles = {("acme", "data analyst"), ("other", "risk analyst")}
    more = [_p("60", "Risk Analyst", desc=DESC), _p("70", "Data Analyst"), _p("80", "Ops Analyst")]
    got = [p.source_job_id for p in pick(entry, postings + more, taken, titles)]
    assert got == ["60", "80"] and ("acme", "ops analyst") in titles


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


def test_annotations_are_consistent():
    from evals.golden import load_candidates, load_cases, load_pointers

    cases, pointers = load_cases(), load_pointers()
    jd_ids = {p["jd_id"] for p in pointers}
    bullets = {b["bullet_id"] for c in load_candidates() for b in c["bullets"]}
    assert len(pointers) in (30, 100) and len({p["sector"] for p in pointers}) >= 8
    assert {r["jd_id"] for r in cases["retrieval"]} == jd_ids  # every JD has annotated clauses
    assert len(cases["retrieval"]) >= 100
    for r in cases["retrieval"]:
        assert r["chunk_id"].startswith(r["jd_id"] + "#") and r["relevant"] and set(r["relevant"]) <= bullets
        assert r["type"] in ("lexical", "semantic", "mixed")
    candidate_ids = {c["candidate_id"] for c in load_candidates()}
    assert {x["candidate_id"] for x in cases["excludes"]} <= candidate_ids
    assert {g["candidate_id"] for g in cases["career_goals"]} <= candidate_ids


def test_samples_only_baseline(tmp_path):
    """With no cache (a fresh clone), the 5 committed samples still run end to end."""
    from evals.golden import SAMPLES, load_cases, run_baseline
    from pipelines.vectors import HashingEmbedder

    sample_ids = {p.stem for p in SAMPLES.glob("jd*.json")}
    assert len(sample_ids) == 5
    report = run_baseline(HashingEmbedder(), cache=tmp_path / "empty")
    assert report["jds_available"] == 5
    expected = sum(r["jd_id"] in sample_ids for r in load_cases()["retrieval"])
    assert report["retrieval"]["hybrid"]["queries"] == expected
    ex = report["excludes"]
    assert ex["text_failures"] == 0 and ex["leak_cases_after_guard"] == 0
    goals = report["career_goals"]["by_case"]
    assert not {"jd29", "jd30"} & set(goals["cg3"]["missed"])  # TPM titles map to the program track
