"""mcp-resume-parser (P2-4): deterministic PDF / DOCX / text resume parsing.

    from resume_parser import extract_text, parse_resume_text, to_profile
    parsed = parse_resume_text(extract_text(data, "resume.pdf"))
    draft = to_profile(parsed, candidate_id="cand_01", resume_version_id="rv_v1")

Run the MCP server with `uv run mcp-resume-parser` (stdio).
"""

from resume_parser.extract import (
    ExtractedDocument,
    FileKind,
    UnsupportedFile,
    extract_text,
)
from resume_parser.parse import (
    Contact,
    ParsedBullet,
    ParsedEducation,
    ParsedExperience,
    ParsedResume,
    Section,
    parse_resume_text,
)
from resume_parser.profile import to_profile


def parse_resume(data: bytes, filename: str | None = None, **kwargs) -> ParsedResume:
    """Extract and parse in one call (kwargs go to `parse_resume_text`)."""
    return parse_resume_text(extract_text(data, filename), **kwargs)


__all__ = [
    "Contact",
    "ExtractedDocument",
    "FileKind",
    "ParsedBullet",
    "ParsedEducation",
    "ParsedExperience",
    "ParsedResume",
    "Section",
    "UnsupportedFile",
    "extract_text",
    "parse_resume",
    "parse_resume_text",
    "to_profile",
]
