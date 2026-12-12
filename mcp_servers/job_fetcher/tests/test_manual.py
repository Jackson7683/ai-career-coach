import httpx
import pytest

from job_fetcher.http import make_client
from job_fetcher.manual import BlockedSourceError, fetch_job_from_url, parse_job_pdf, route_ats_url
from pipelines.transform.models import JobSource


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("https://job-boards.greenhouse.io/stripe/jobs/8138044", ("greenhouse", {"board": "stripe", "job_id": "8138044"})),
        ("https://boards.greenhouse.io/embed/job_app?for=stripe&token=1", ("greenhouse", {"board": "stripe", "job_id": "1"})),
        ("https://jobs.lever.co/palantir/6ed76ce8/apply", ("lever", {"board": "palantir", "job_id": "6ed76ce8", "eu": "False"})),
        ("https://jobs.ashbyhq.com/linear/d3bc1ced", ("ashby", {"board": "linear", "job_id": "d3bc1ced"})),
        ("https://example.com/careers/123", None),
    ],
)
def test_route_ats_url(url, expected):
    assert route_ats_url(url) == expected


@pytest.mark.parametrize("url", [
    "https://www.linkedin.com/jobs/view/123",
    "https://linkedin.com/jobs/view/123",
    "https://lnkd.in/abc",
    "http://127.0.0.1:8080/admin",
    "http://localhost/x",
    "file:///etc/passwd",
])
def test_manual_url_refuses_blocked_and_private(url):
    with pytest.raises((BlockedSourceError, ValueError)):
        fetch_job_from_url(url, client=make_client(httpx.MockTransport(lambda r: httpx.Response(200))))


def _tiny_pdf(text: str) -> bytes:
    stream = f"BT /F1 12 Tf 72 720 Td ({text}) Tj ET".encode()
    objs = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
        b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents 4 0 R "
        b"/Resources << /Font << /F1 5 0 R >> >> >>",
        b"<< /Length %d >>\nstream\n" % len(stream) + stream + b"\nendstream",
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
    ]
    out, offsets = bytearray(b"%PDF-1.4\n"), []
    for i, body in enumerate(objs, 1):
        offsets.append(len(out))
        out += b"%d 0 obj\n" % i + body + b"\nendobj\n"
    xref = len(out)
    out += b"xref\n0 %d\n0000000000 65535 f \n" % (len(objs) + 1)
    out += b"".join(b"%010d 00000 n \n" % o for o in offsets)
    out += b"trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n" % (len(objs) + 1, xref)
    return bytes(out)


def test_parse_job_pdf():
    job = parse_job_pdf(_tiny_pdf("Staff Backend Engineer"), company="Acme")
    assert job.source is JobSource.MANUAL_PDF
    assert job.title == "Staff Backend Engineer"
    assert job.company == "Acme"
    assert len(job.source_job_id) == 16
