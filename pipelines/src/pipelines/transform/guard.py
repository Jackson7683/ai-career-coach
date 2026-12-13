"""One call that runs the P1-3 steps on a fetched posting, in pipeline order.

1. Fingerprint the HTML-cleaned description (before scrubbing or masking, so
   changing those rules later never changes existing fingerprints).
2. Scrub prompt injections.
3. Mask PII (optional: pass a `PiiMasker`, or `None` where the `pii` extra is
   not installed).

Deduplication against a store happens before this in the ingestion DAG, so
known postings never reach the slower PII step:

    store = InMemoryDedupStore()          # Postgres-backed in P1-4
    for posting in fetched:
        if store.upsert(posting).is_new:
            guarded = guard_posting(posting, masker)
            ...land guarded.posting in S3...
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from pipelines.transform.fingerprint import fingerprint_posting
from pipelines.transform.injection import Finding, frame_untrusted_jd, scrub_injection
from pipelines.transform.models import JobPosting

if TYPE_CHECKING:
    from pipelines.transform.pii import MaskedEntity, PiiMasker


@dataclass(frozen=True)
class GuardedPosting:
    posting: JobPosting
    fingerprint: str
    injection_findings: list[Finding] = field(default_factory=list)
    pii_entities: list[MaskedEntity] = field(default_factory=list)

    @property
    def flagged(self) -> bool:
        """True when the scrubber removed something; worth logging or reviewing."""
        return bool(self.injection_findings)

    def framed_description(self) -> str:
        """The description wrapped for an LLM prompt."""
        return frame_untrusted_jd(
            self.posting.description_text,
            source=self.posting.source.value,
            job_id=self.posting.source_job_id,
            company=self.posting.company,
        )


def guard_posting(posting: JobPosting, masker: PiiMasker | None = None) -> GuardedPosting:
    fingerprint = fingerprint_posting(posting)
    scrubbed = scrub_injection(posting.description_text)
    text = scrubbed.text
    entities: list[MaskedEntity] = []
    if masker is not None:
        masked = masker.mask(text)
        text, entities = masked.text, masked.entities
    title_scrub = scrub_injection(posting.title)
    return GuardedPosting(
        posting=posting.model_copy(update={"description_text": text, "title": title_scrub.text or posting.title}),
        fingerprint=fingerprint,
        injection_findings=[*title_scrub.findings, *scrubbed.findings],
        pii_entities=entities,
    )
