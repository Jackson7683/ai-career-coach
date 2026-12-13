from datetime import UTC, datetime, timedelta

from pipelines.transform import (
    InMemoryDedupStore,
    JobPosting,
    JobSource,
    filter_new,
    fingerprint_parts,
    fingerprint_posting,
)

T0 = datetime(2026, 12, 1, tzinfo=UTC)
DESC = "Build payment APIs in Go and Postgres.\n- 5+ years backend experience\n- C++ a plus"


def _posting(**overrides) -> JobPosting:
    data = {
        "source": JobSource.GREENHOUSE,
        "source_job_id": "123",
        "board": "stripe",
        "company": "Stripe",
        "title": "Senior Backend Engineer",
        "description_text": DESC,
        "fetched_at": T0,
    }
    data.update(overrides)
    return JobPosting(**data)


def test_fingerprint_is_sha256_hex_and_stable():
    fp = fingerprint_posting(_posting())
    assert len(fp) == 64 and int(fp, 16) >= 0
    assert fp == fingerprint_posting(_posting())


def test_fingerprint_ignores_formatting_noise_and_source():
    noisy = _posting(
        source=JobSource.MANUAL_URL,
        source_job_id="url-hash",
        company="STRIPE, Inc.",
        title="Sr. Backend Engineer",
        description_text="  BUILD payment APIs in Go and Postgres!\n\n• 5+ years backend​ experience - C++ a plus ",
    )
    assert fingerprint_posting(noisy) == fingerprint_posting(_posting())


def test_fingerprint_changes_with_meaningful_differences():
    base = fingerprint_posting(_posting())
    assert fingerprint_posting(_posting(company="Plaid")) != base
    assert fingerprint_posting(_posting(title="Staff Backend Engineer")) != base
    assert fingerprint_posting(_posting(description_text=DESC.replace("Go", "Rust"))) != base
    # C++ and C must not collapse to the same token.
    assert fingerprint_parts("x", "C++ Developer", "d") != fingerprint_parts("x", "C Developer", "d")


def test_fingerprint_falls_back_to_board_when_company_missing():
    assert fingerprint_posting(_posting(company=None)) == fingerprint_posting(_posting())


def test_duplicate_only_updates_timestamp_and_frequency():
    store = InMemoryDedupStore()
    first = store.upsert(_posting())
    assert first.is_new
    assert first.record.first_seen_at == first.record.last_seen_at == T0
    assert first.record.frequency_index == 1

    later = T0 + timedelta(days=1)
    again = store.upsert(_posting(source_job_id="999", fetched_at=later))
    assert not again.is_new
    assert len(store) == 1
    rec = again.record
    assert rec.last_seen_at == later
    assert rec.frequency_index == 2
    # Everything else is untouched: identity stays with the first sighting.
    assert rec.first_seen_at == T0
    assert (rec.source, rec.source_job_id, rec.fingerprint) == (
        first.record.source,
        first.record.source_job_id,
        first.record.fingerprint,
    )


def test_out_of_order_sighting_does_not_move_last_seen_backwards():
    store = InMemoryDedupStore()
    store.upsert(_posting(), seen_at=T0 + timedelta(days=2))
    rec = store.upsert(_posting(), seen_at=T0).record
    assert rec.last_seen_at == T0 + timedelta(days=2)
    assert rec.frequency_index == 2


def test_filter_new_drops_duplicates_within_and_across_batches():
    store = InMemoryDedupStore()
    a, b = _posting(), _posting(title="Data Engineer")
    assert filter_new([a, b, a], store) == [a, b]
    assert filter_new([b, _posting(company="Plaid")], store) == [_posting(company="Plaid")]
    assert store.get(fingerprint_posting(a)).frequency_index == 2
