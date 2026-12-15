"""Check whether an ATS board exists, through the same public APIs as ingestion.

`HttpProber` calls Greenhouse / Lever / Ashby (lazy `job_fetcher` import, like
`pipelines.ingest`) with a per-host minimum interval, so a weekly run of a few
thousand probes stays polite. `SampleProber` answers from a JSON map for
offline runs and tests.
"""

from __future__ import annotations

import json
import logging
import threading
import time
from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor
from importlib import resources
from typing import Any, Protocol

from pipelines.registry.models import BoardRef, CompanyCandidate, ProbeResult, ProbeStatus
from pipelines.registry.slugs import names_match, slug_candidates

log = logging.getLogger(__name__)

GREENHOUSE_JOBS = "https://boards-api.greenhouse.io/v1/boards/{token}/jobs"
LEVER_POSTINGS = "https://api.lever.co/v0/postings/{token}"
ASHBY_BOARD = "https://api.ashbyhq.com/posting-api/job-board/{token}"


class Prober(Protocol):
    def probe(self, board: BoardRef) -> ProbeResult: ...


class _HostThrottle:
    """At most one request per `interval` seconds per host, across threads."""

    def __init__(self, interval: float) -> None:
        self.interval = interval
        self._next: dict[str, float] = {}
        self._lock = threading.Lock()

    def wait(self, host: str) -> None:
        with self._lock:
            now = time.monotonic()
            at = max(now, self._next.get(host, 0.0))
            self._next[host] = at + self.interval
        if at > now:
            time.sleep(at - now)


class HttpProber:
    def __init__(self, client: Any = None, min_interval: float = 0.25) -> None:
        self._client = client
        self._throttle = _HostThrottle(min_interval)

    def _get(self, url: str, params: dict[str, Any] | None = None) -> Any:
        from job_fetcher.connectors.base import get_json

        self._throttle.wait(url.split("/")[2])
        return get_json(url, self._client, params=params)

    def probe(self, board: BoardRef) -> ProbeResult:
        from job_fetcher.connectors.base import ConnectorError, check_slug

        try:
            token = check_slug(board.token)
            if board.provider == "greenhouse":
                jobs = (self._get(GREENHOUSE_JOBS.format(token=token)) or {}).get("jobs") or []
                name = next((j.get("company_name") for j in jobs if j.get("company_name")), None)
                return ProbeResult(board, ProbeStatus.OK, len(jobs), name)
            if board.provider == "lever":
                jobs = self._get(LEVER_POSTINGS.format(token=token), {"mode": "json"})
                if not isinstance(jobs, list):
                    return ProbeResult(board, ProbeStatus.ERROR, error=f"unexpected Lever payload {type(jobs)}")
                return ProbeResult(board, ProbeStatus.OK, len(jobs))
            if board.provider == "usajobs":
                from job_fetcher.connectors import usajobs

                self._throttle.wait("data.usajobs.gov")
                return ProbeResult(board, ProbeStatus.OK, usajobs.search_count(token, self._client))
            if board.provider == "ashby":
                jobs = (self._get(ASHBY_BOARD.format(token=token)) or {}).get("jobs") or []
                return ProbeResult(board, ProbeStatus.OK, sum(1 for j in jobs if j.get("isListed", True)))
            return ProbeResult(board, ProbeStatus.ERROR, error=f"unknown provider {board.provider!r}")
        except ValueError as exc:  # bad token
            return ProbeResult(board, ProbeStatus.NOT_FOUND, error=str(exc))
        except ConnectorError as exc:
            status = ProbeStatus.NOT_FOUND if exc.status_code == 404 else ProbeStatus.ERROR
            return ProbeResult(board, status, error=str(exc)[:500])


class SampleProber:
    """Offline prober: `{"greenhouse/stripe": {"job_count": 3, "company_name": "Stripe"}, ...}`.

    Boards not in the map are 404s; `{"error": "..."}` simulates an outage.
    """

    def __init__(self, answers: dict[str, dict[str, Any]] | None = None) -> None:
        if answers is None:
            text = resources.files("pipelines.registry").joinpath("data/sample_probes.json").read_text("utf-8")
            answers = json.loads(text)["boards"]
        self.answers = {k.lower(): v for k, v in answers.items()}
        self.calls: list[BoardRef] = []

    def probe(self, board: BoardRef) -> ProbeResult:
        self.calls.append(board)
        a = self.answers.get(board.label().lower())
        if a is None:
            return ProbeResult(board, ProbeStatus.NOT_FOUND, error="404 (sample)")
        if a.get("error"):
            return ProbeResult(board, ProbeStatus.ERROR, error=a["error"])
        return ProbeResult(board, ProbeStatus.OK, int(a.get("job_count", 0)), a.get("company_name"))


def discover_board(prober: Prober, cand: CompanyCandidate,
                   providers: Iterable[str] = ("greenhouse", "lever", "ashby"),
                   max_tokens: int = 3) -> tuple[ProbeResult | None, bool]:
    """Find the candidate's board. Returns (best hit or None, any_error).

    Known boards (seed file) are only verified. Otherwise every provider is
    tried with up to `max_tokens` guessed tokens; the hit with most jobs wins. A Greenhouse
    hit whose company name clearly differs is rejected, and loose guesses
    (first word only) need that name to match.
    """
    hits: list[ProbeResult] = []
    any_error = False
    if cand.boards:
        for b in cand.boards:
            r = prober.probe(b)
            any_error |= r.status is ProbeStatus.ERROR
            if r.found:
                hits.append(r)
    else:
        guesses = slug_candidates(cand.company_name, cand.website, cand.slug_hints)
        strict = [g for g in guesses if not g[1]][:max_tokens]
        guesses = strict + [g for g in guesses if g[1]]
        for provider in providers:
            for token, loose in guesses:
                if loose and provider != "greenhouse":
                    continue
                r = prober.probe(BoardRef(provider, token))
                any_error |= r.status is ProbeStatus.ERROR
                if not r.found:
                    continue
                if r.api_company_name and not names_match(cand.company_name, r.api_company_name):
                    log.info("Skip %s for %r: board belongs to %r", r.board.label(), cand.company_name,
                             r.api_company_name)
                    continue
                if loose and not r.api_company_name:
                    continue
                hits.append(r)
                break  # first matching token per provider
    best = max(hits, key=lambda r: r.job_count, default=None)
    return best, any_error


def discover_many(prober: Prober, candidates: list[CompanyCandidate], workers: int = 4,
                  on_result: Callable[[CompanyCandidate, ProbeResult | None, bool], None] | None = None,
                  ) -> list[tuple[CompanyCandidate, ProbeResult | None, bool]]:
    """`discover_board` over many candidates in a small thread pool (the throttle keeps hosts polite)."""
    def one(c: CompanyCandidate) -> tuple[CompanyCandidate, ProbeResult | None, bool]:
        best, err = discover_board(prober, c)
        if on_result:
            on_result(c, best, err)
        return c, best, err

    if workers <= 1:
        return [one(c) for c in candidates]
    with ThreadPoolExecutor(max_workers=workers) as pool:
        return list(pool.map(one, candidates))
