"""Manual job description input: a URL the user pastes, or an uploaded PDF.

Known ATS URLs (Greenhouse, Lever, Ashby) are routed to their public JSON APIs.
Other URLs are fetched once as plain HTTP (no headless browser, no login) and
reduced to text. LinkedIn and other sites whose terms forbid automated access
are refused outright (CLAUDE.md hard rule 2).
"""

from __future__ import annotations

import hashlib
import io
import ipaddress
import re
import socket
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import httpx
from pypdf import PdfReader

from job_fetcher.connectors import ashby, greenhouse, lever
from job_fetcher.connectors.base import ConnectorError
from job_fetcher.http import make_client
from pipelines.transform.models import JobPosting, JobSource
from pipelines.transform.sanitize import clean_plain_text, html_to_text

BLOCKED_DOMAINS = ("linkedin.com", "lnkd.in", "indeed.com", "glassdoor.com")
MAX_BYTES = 5 * 1024 * 1024


class BlockedSourceError(ValueError):
    """The URL points at a site we must not fetch from."""


def _host_matches(host: str, domain: str) -> bool:
    return host == domain or host.endswith("." + domain)


def _check_public_url(url: str) -> urlparse:
    parsed = urlparse(url.strip())
    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        raise ValueError(f"Only http(s) URLs are supported: {url!r}")
    host = parsed.hostname.lower()
    if any(_host_matches(host, d) for d in BLOCKED_DOMAINS):
        raise BlockedSourceError(
            f"{host} is not an allowed source. Paste the job text or upload a PDF instead."
        )
    try:
        infos = socket.getaddrinfo(host, None)
    except socket.gaierror as exc:
        raise ConnectorError(f"Cannot resolve {host}") from exc
    for info in infos:
        ip = ipaddress.ip_address(info[4][0])
        if not ip.is_global:
            raise BlockedSourceError(f"{host} resolves to a non-public address")
    return parsed


def route_ats_url(url: str) -> tuple[str, dict[str, str]] | None:
    """Return (connector, args) if the URL is a hosted ATS job page."""
    parsed = urlparse(url.strip())
    host = (parsed.hostname or "").lower()
    parts = [p for p in parsed.path.split("/") if p]
    query = parse_qs(parsed.query)
    if host in {"boards.greenhouse.io", "job-boards.greenhouse.io", "job-boards.eu.greenhouse.io"}:
        if len(parts) >= 3 and parts[1] == "jobs":
            return "greenhouse", {"board": parts[0], "job_id": parts[2]}
        if parts[:2] == ["embed", "job_app"] and "for" in query and "token" in query:
            return "greenhouse", {"board": query["for"][0], "job_id": query["token"][0]}
    if host in {"jobs.lever.co", "jobs.eu.lever.co"} and len(parts) >= 2:
        return "lever", {"board": parts[0], "job_id": parts[1], "eu": str(host == "jobs.eu.lever.co")}
    if host == "jobs.ashbyhq.com" and len(parts) >= 2:
        return "ashby", {"board": parts[0], "job_id": parts[1]}
    return None


def _short_hash(data: bytes | str) -> str:
    if isinstance(data, str):
        data = data.encode()
    return hashlib.sha256(data).hexdigest()[:16]


_TITLE_RE = re.compile(r"<title[^>]*>(.*?)</title>", re.IGNORECASE | re.DOTALL)
_OG_TITLE_RE = re.compile(
    r"<meta[^>]+property=[\"']og:title[\"'][^>]+content=[\"']([^\"']+)", re.IGNORECASE
)


def fetch_job_from_url(url: str, client: httpx.Client | None = None) -> JobPosting:
    routed = route_ats_url(url)
    if routed:
        name, args = routed
        if name == "greenhouse":
            return greenhouse.fetch_job(args["board"], args["job_id"], client)
        if name == "lever":
            return lever.fetch_job(args["board"], args["job_id"], client, eu=args["eu"] == "True")
        return ashby.fetch_job(args["board"], args["job_id"], client)

    _check_public_url(url)
    own = client is None
    client = client or make_client()
    try:
        resp = client.get(url, headers={"Accept": "text/html,application/pdf;q=0.9,*/*;q=0.5"})
    except httpx.HTTPError as exc:
        raise ConnectorError(f"GET {url} failed: {exc}") from exc
    finally:
        if own:
            client.close()
    if resp.status_code >= 400:
        raise ConnectorError(f"GET {url} returned HTTP {resp.status_code}")
    body = resp.content[:MAX_BYTES]
    if "pdf" in resp.headers.get("content-type", "") or body.startswith(b"%PDF"):
        posting = parse_job_pdf(body)
        return posting.model_copy(update={"source": JobSource.MANUAL_URL, "job_url": url})

    html_text = body.decode(resp.encoding or "utf-8", errors="replace")
    m = _OG_TITLE_RE.search(html_text) or _TITLE_RE.search(html_text)
    title = html_to_text(m.group(1)) if m else ""
    text = html_to_text(html_text)
    if not text:
        raise ConnectorError(f"No readable text at {url}")
    return JobPosting(
        source=JobSource.MANUAL_URL,
        source_job_id=_short_hash(url),
        title=title or text.split("\n", 1)[0][:200],
        description_text=text,
        job_url=url,
    )


def parse_job_pdf(data: bytes | str | Path, title: str | None = None,
                  company: str | None = None) -> JobPosting:
    """Extract a job description from PDF bytes or a file path."""
    if isinstance(data, (str, Path)):
        data = Path(data).read_bytes()
    if len(data) > MAX_BYTES:
        raise ValueError("PDF is larger than 5 MB")
    reader = PdfReader(io.BytesIO(data))
    text = clean_plain_text("\n".join(page.extract_text() or "" for page in reader.pages))
    if not text:
        raise ConnectorError("PDF has no extractable text (scanned image?)")
    return JobPosting(
        source=JobSource.MANUAL_PDF,
        source_job_id=_short_hash(data),
        company=company,
        title=title or text.split("\n", 1)[0][:200],
        description_text=text,
    )
