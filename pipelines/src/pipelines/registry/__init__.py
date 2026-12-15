"""Company & ATS board registry (P1-7): which boards `ats_ingestion` polls.

`company_discovery_dag.py` runs `pipelines.registry.discover` weekly: candidates
from the seed file, YC (yc-oss/api) and the S&P 500 list, plus user-pasted URLs,
are probed against the public Greenhouse / Lever / Ashby APIs; boards with open
jobs land in `ops.company_boards` and are mirrored into
`warehouse.dim_companies`. `ats_ingestion` records each fetch, and a board is
paused after `PAUSE_AFTER_404S` consecutive 404s.
"""

from pipelines.registry.models import ATS_PROVIDERS, BoardRef, CompanyCandidate, ProbeResult, ProbeStatus
from pipelines.registry.store import PAUSE_AFTER_404S, submit_board_url
from pipelines.registry.urls import parse_board_url

__all__ = [
    "ATS_PROVIDERS",
    "PAUSE_AFTER_404S",
    "BoardRef",
    "CompanyCandidate",
    "ProbeResult",
    "ProbeStatus",
    "parse_board_url",
    "submit_board_url",
]
