"""Connectors for public ATS job-board APIs and USAJobs (official open data). No LinkedIn, no scraping."""

from job_fetcher.connectors import ashby, greenhouse, lever, usajobs
from job_fetcher.connectors.base import ConnectorError

CONNECTORS = {"greenhouse": greenhouse, "lever": lever, "ashby": ashby, "usajobs": usajobs}

__all__ = ["CONNECTORS", "ConnectorError", "ashby", "greenhouse", "lever", "usajobs"]
