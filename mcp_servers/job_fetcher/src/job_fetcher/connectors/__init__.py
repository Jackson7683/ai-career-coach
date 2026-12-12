"""Connectors for public ATS job-board APIs. No LinkedIn, no scraping."""

from job_fetcher.connectors import ashby, greenhouse, lever
from job_fetcher.connectors.base import ConnectorError

CONNECTORS = {"greenhouse": greenhouse, "lever": lever, "ashby": ashby}

__all__ = ["CONNECTORS", "ConnectorError", "ashby", "greenhouse", "lever"]
