"""Plain data types for the company & ATS board registry."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from enum import StrEnum
from typing import Any

from pipelines.warehouse.db import sha_key

ATS_PROVIDERS: tuple[str, ...] = ("greenhouse", "lever", "ashby")
# Everything `ats_ingestion` can poll: the ATS boards plus USAJobs agencies (board = agency code).
BOARD_PROVIDERS: tuple[str, ...] = (*ATS_PROVIDERS, "usajobs")


class ProbeStatus(StrEnum):
    OK = "ok"
    NOT_FOUND = "not_found"  # the API answered 404: no such board
    ERROR = "error"          # timeout, 5xx, bad payload: says nothing about the board


def board_id(provider: str, token: str) -> str:
    return sha_key("board", provider, token.strip().lower())


@dataclass(frozen=True)
class BoardRef:
    provider: str
    token: str

    @property
    def board_id(self) -> str:
        return board_id(self.provider, self.token)

    def label(self) -> str:
        return f"{self.provider}/{self.token}"


@dataclass
class CompanyCandidate:
    """A company from a directory (or the seed file), maybe with a known board."""

    source: str                      # seed | yc | sp500 | user_url
    company_name: str
    website: str | None = None
    industry_sector: str | None = None
    slug_hints: list[str] = field(default_factory=list)  # e.g. the directory's own slug
    boards: list[BoardRef] = field(default_factory=list)  # known boards: verified, not guessed

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> CompanyCandidate:
        d = dict(d)
        d["boards"] = [BoardRef(**b) for b in d.get("boards") or []]
        return cls(**d)


@dataclass(frozen=True)
class ProbeResult:
    board: BoardRef
    status: ProbeStatus
    job_count: int = 0
    api_company_name: str | None = None  # only Greenhouse names the company
    error: str | None = None

    @property
    def found(self) -> bool:
        """A live board with at least one job (empty boards are often abandoned)."""
        return self.status is ProbeStatus.OK and self.job_count > 0
