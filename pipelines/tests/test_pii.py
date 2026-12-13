import pytest

pytest.importorskip("presidio_analyzer", reason="needs the 'pii' extra")

from pipelines.transform.pii import RESUME_ENTITIES, PiiMasker, mask_jd_text, mask_resume_text  # noqa: E402


def test_jd_masking_removes_recruiter_contact_but_keeps_job_data():
    text = "Questions? Email jane.doe@stripe.com or call +1 (415) 555-0134. Office in San Francisco; report to Jane Doe."
    result = mask_jd_text(text)
    assert "jane.doe@stripe.com" not in result.text
    assert "555-0134" not in result.text
    assert "[EMAIL_ADDRESS]" in result.text and "[PHONE_NUMBER]" in result.text
    # JD preset keeps locations and names: they are job data, not candidate PII.
    assert "San Francisco" in result.text
    assert {e.entity_type for e in result.entities} == {"EMAIL_ADDRESS", "PHONE_NUMBER"}


def test_resume_masking_removes_name_address_ssn_and_phone():
    text = "John Smith, 742 Evergreen Terrace, Springfield. SSN 078-05-1120. Phone 212-555-0199. john@gmail.com"
    result = mask_resume_text(text)
    for secret in ["John Smith", "742 Evergreen Terrace", "078-05-1120", "212-555-0199", "john@gmail.com"]:
        assert secret not in result.text
    assert "[STREET_ADDRESS]" in result.text
    assert "<" not in result.text  # placeholders never look like markup


def test_text_without_pii_is_unchanged():
    text = "Design distributed systems in Go and Kafka."
    assert mask_jd_text(text).text == text
    assert mask_jd_text("").text == ""


def test_resume_allow_list_protects_skill_names_from_ner():
    text = "Design distributed systems in Go and Kafka."
    # The small spaCy model tags these as LOCATION / PERSON without an allow list.
    assert PiiMasker(RESUME_ENTITIES, allow_list=["Go", "Kafka"]).mask(text).text == text
