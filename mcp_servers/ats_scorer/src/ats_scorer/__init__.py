"""mcp-ats-scorer (P2-4): deterministic ATS score and Skill-Graph match score.

    from ats_scorer import JobDescription, score_resume
    report = score_resume(parsed_resume, JobDescription(title, text))       # offline
    from ats_scorer.graph import skill_graph_match                         # needs Neo4j

Run the MCP server with `uv run mcp-ats-scorer` (stdio).
"""

from ats_scorer.score import (
    WEIGHTS,
    AtsReport,
    Check,
    JobDescription,
    KeywordHit,
    score_resume,
)

__all__ = ["WEIGHTS", "AtsReport", "Check", "JobDescription", "KeywordHit", "score_resume"]
