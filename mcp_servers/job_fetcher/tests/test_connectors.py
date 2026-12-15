import json
from pathlib import Path

import httpx
import pytest

from job_fetcher.connectors import ConnectorError, ashby, greenhouse, lever
from job_fetcher.http import make_client
from pipelines.transform.models import JobPosting, JobSource, WorkplaceType

RAW = Path(__file__).resolve().parents[1] / "samples" / "raw"


def load(name: str):
    return json.loads((RAW / name).read_text())


def client_for(routes: dict[str, object]) -> httpx.Client:
    """Mock client: maps URL path -> JSON body (404 otherwise)."""
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        body = routes.get(request.url.path)
        if body is None:
            return httpx.Response(404, json={"ok": False, "error": "Document not found"})
        return httpx.Response(200, json=body)

    c = make_client(httpx.MockTransport(handler))
    c.seen = seen  # type: ignore[attr-defined]
    return c


def test_greenhouse_job_is_unescaped_and_sanitized():
    c = client_for({"/v1/boards/stripe/jobs/8138044": load("greenhouse_stripe_job_8138044.json")})
    job = greenhouse.fetch_job("stripe", 8138044, c)
    assert isinstance(job, JobPosting)
    assert job.source is JobSource.GREENHOUSE
    assert job.company == "Stripe"
    assert job.title == "Account Executive, AI Sales"
    assert job.department == "1654 Account Executives (AI)"
    assert job.published_at.isoformat() == "2026-09-18T13:27:51-04:00"
    text = job.description_text
    assert text.startswith("About Stripe\n\nStripe is a financial infrastructure platform")
    assert "everyone's reach" in text
    assert "<" not in text and "&lt;" not in text and "&amp;" not in text and "nbsp" not in text
    assert "- Drive deal strategy and commercial negotiations for large, complex renewals" in text


def test_greenhouse_list_requests_content():
    data = {"jobs": [load("greenhouse_stripe_job_8138044.json")], "meta": {"total": 1}}
    c = client_for({"/v1/boards/stripe/jobs": data})
    jobs = greenhouse.fetch_jobs("stripe", limit=5, client=c)
    assert [j.source_job_id for j in jobs] == ["8138044"]
    assert c.seen[0].url.params["content"] == "true"


def test_greenhouse_pay_ranges():
    raw = load("greenhouse_stripe_job_8138044.json")
    raw["pay_input_ranges"] = [{"min_cents": 15000000, "max_cents": 20000000, "currency_type": "USD", "title": "Base"}]
    comp = greenhouse.normalize(raw, "stripe").compensation
    assert (comp.currency, comp.min_amount, comp.max_amount) == ("USD", 150000.0, 200000.0)


def test_lever_postings():
    c = client_for({"/v0/postings/palantir": load("lever_palantir_postings_limit1.json")})
    [job] = lever.fetch_jobs("palantir", limit=1, client=c)
    assert job.source is JobSource.LEVER
    assert job.title == "Administrative Business Partner"
    assert job.workplace_type is WorkplaceType.HYBRID
    assert job.country == "SG"
    assert job.employment_type == "Full-time"
    assert job.team == "Administrative"
    assert job.published_at.year == 2026
    assert "What We Require\n- At least three years" in job.description_text
    assert str(job.apply_url).endswith("/apply")
    assert c.seen[0].url.params["mode"] == "json"


def test_lever_unknown_company_raises():
    c = client_for({})
    with pytest.raises(ConnectorError, match="Not found"):
        lever.fetch_jobs("plaid", client=c)


def test_ashby_board():
    c = client_for({"/posting-api/job-board/linear": load("ashby_linear_job_board.json")})
    [job] = ashby.fetch_jobs("linear", client=c)
    assert job.source is JobSource.ASHBY
    assert job.workplace_type is WorkplaceType.REMOTE
    assert (job.department, job.team, job.location) == ("Product", "Engineering", "Europe")
    assert job.description_text.startswith("At Linear, we're building")
    assert job.compensation is None
    assert c.seen[0].url.params["includeCompensation"] == "true"


def test_ashby_compensation_and_unlisted():
    raw = load("ashby_linear_job_board.json")
    job = dict(raw["jobs"][0])
    job["compensation"] = {
        "scrapeableCompensationSalarySummary": "$180K - $250K",
        "summaryComponents": [{"compensationType": "Salary", "interval": "1 YEAR",
                               "currencyCode": "USD", "minValue": 180000, "maxValue": 250000}],
    }
    hidden = dict(job, id="hidden", isListed=False)
    c = client_for({"/posting-api/job-board/linear": {"jobs": [job, hidden]}})
    jobs = ashby.fetch_jobs("linear", client=c)
    assert [j.source_job_id for j in jobs] == [job["id"]]
    assert jobs[0].compensation.summary == "$180K - $250K"
    assert jobs[0].compensation.max_amount == 250000


@pytest.mark.parametrize("bad", ["../etc", "a/b", "", "x?y=1"])
def test_board_slug_validation(bad):
    with pytest.raises(ValueError):
        greenhouse.fetch_raw(bad, client=client_for({}))


def test_connector_errors_carry_http_status():
    """The registry (P1-7) pauses boards on repeated 404s only, so the status must survive."""
    with pytest.raises(ConnectorError) as missing:
        greenhouse.fetch_jobs("gone", client=client_for({}))
    assert missing.value.status_code == 404
    flaky = make_client(httpx.MockTransport(lambda r: httpx.Response(503)))
    with pytest.raises(ConnectorError) as down:
        ashby.fetch_jobs("linear", client=flaky)
    assert down.value.status_code == 503


# --- USAJobs ------------------------------------------------------------------------

from job_fetcher.connectors import usajobs  # noqa: E402


def test_usajobs_normalizes_sample():
    items = usajobs.items_from_raw(load("usajobs_vata_search.json"))
    nurse, it = (usajobs.normalize(i, "VATA") for i in items)
    assert nurse.source is JobSource.USAJOBS and nurse.board == "vata"
    assert nurse.company == "Veterans Health Administration"
    assert nurse.department == "Department of Veterans Affairs"
    assert nurse.title == "Registered Nurse - Intensive Care Unit"
    assert nurse.compensation.min_amount == 85000 and nurse.compensation.interval == "per year"
    assert nurse.description_text.startswith("Summary\nProvide direct patient care")
    assert "- Administer medications" in nurse.description_text and "RN license" in nurse.description_text
    assert nurse.employment_type == "Full-time"
    assert it.workplace_type is WorkplaceType.REMOTE


def test_usajobs_sends_credentials_and_pages(monkeypatch):
    monkeypatch.setenv("USAJOBS_API_KEY", "test-key")
    monkeypatch.setenv("USAJOBS_EMAIL", "dev@example.com")
    seen = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        page = int(request.url.params.get("Page", 1))
        n = int(request.url.params["ResultsPerPage"])
        item = {"MatchedObjectId": str(page), "MatchedObjectDescriptor": {"PositionTitle": f"Job {page}"}}
        return httpx.Response(200, json={"SearchResult": {
            "SearchResultCountAll": 2, "SearchResultItems": [item][:n], "UserArea": {"NumberOfPages": "2"}}})

    client = make_client(httpx.MockTransport(handler))
    assert usajobs.search_count("vata", client) == 2
    jobs = usajobs.fetch_jobs("vata", client=client)
    assert [j.title for j in jobs] == ["Job 1", "Job 2"]
    req = seen[-1]
    assert req.headers["Authorization-Key"] == "test-key" and req.headers["User-Agent"] == "dev@example.com"
    assert req.url.params["Organization"] == "VATA"
    assert "Authorization-Key" not in client.headers  # shared clients stay clean


def test_usajobs_without_credentials_is_not_a_404(monkeypatch):
    monkeypatch.delenv("USAJOBS_API_KEY", raising=False)
    monkeypatch.delenv("USAJOBS_EMAIL", raising=False)
    assert not usajobs.has_credentials()
    with pytest.raises(ConnectorError) as exc:
        usajobs.fetch_raw("VATA")
    assert exc.value.status_code is None
