from datetime import UTC, datetime

from pipelines import lake
from pipelines.lake import StagedPosting
from pipelines.transform import JobPosting, JobSource

AT = datetime(2026, 12, 13, 4, 5, 6, 789, tzinfo=UTC)


def test_keys_are_partitioned_by_date():
    assert lake.raw_key("greenhouse", "stripe", AT) == "raw/greenhouse/stripe/dt=2026-12-13/20261213T040506000789Z.json"
    assert lake.raw_key("lever", "../etc", AT).startswith("raw/lever/.._etc/")
    assert lake.postings_key(AT) == "postings/dt=2026-12-13/20261213T040506000789Z.jsonl"


def test_staged_roundtrip_and_listing(fake_s3):
    s3 = fake_s3
    s3.page_size = 1
    p = JobPosting(source=JobSource.ASHBY, source_job_id="x", company="Linear", title="Engineer", description_text="d")
    rec = StagedPosting(fingerprint="f" * 64, posting=p, first_seen_at=AT, injection_rules=["role_override"])
    assert rec.injection_flagged
    assert lake.put_staged(s3, "b", "postings/dt=2026-12-13/a.jsonl", [rec, rec]) == 2
    lake.put_staged(s3, "b", "postings/dt=2026-12-14/c.jsonl", [])
    assert lake.read_staged(s3, "b", "postings/dt=2026-12-13/a.jsonl") == [rec, rec]
    assert lake.read_staged(s3, "b", "postings/dt=2026-12-14/c.jsonl") == []
    assert list(lake.list_keys(s3, "b", "postings/")) == [
        "postings/dt=2026-12-13/a.jsonl", "postings/dt=2026-12-14/c.jsonl",
    ]
