"""Repo-wide pytest setup.

pytest's importlib mode names test modules after their path (`pipelines.tests.test_x`)
and registers a placeholder `pipelines` module for the folder when the real package
isn't imported yet, which hides `pipelines.transform`. Importing the workspace
packages first keeps the real ones in `sys.modules`, so single test files run too.
"""

import job_fetcher  # noqa: F401
import pipelines.transform  # noqa: F401
import evals  # noqa: F401
