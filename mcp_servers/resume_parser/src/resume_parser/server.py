"""MCP server for the resume parser (stdio transport by default).

Run: uv run mcp-resume-parser
"""

from __future__ import annotations

import base64
import binascii
from datetime import date
from typing import Any

from mcp.server.mcpserver import MCPServer

from resume_parser import UnsupportedFile, parse_resume, parse_resume_text, to_profile

mcp = MCPServer(
    name="resume-parser",
    instructions=(
        "Parse a candidate's resume (PDF, DOCX or plain text) into experiences, bullets, education and "
        "skills, deterministically. Contact details are never returned, only whether they are present. "
        "A low `confidence` or non-empty `warnings` means the layout needs a human or LLM look."
    ),
)


def _decode(file_base64: str) -> bytes:
    try:
        return base64.b64decode(file_base64, validate=True)
    except (binascii.Error, ValueError) as exc:
        raise ValueError("file_base64 is not valid base64") from exc


def _as_of(value: str | None) -> date | None:
    return date.fromisoformat(value) if value else None


@mcp.tool(name="parse_resume")
def parse_resume_tool(file_base64: str, filename: str | None = None, as_of: str | None = None) -> dict[str, Any]:
    """Parse an uploaded resume file (base64 bytes of a PDF, DOCX or UTF-8 text file).
    `as_of` (YYYY-MM-DD) gives current jobs a tenure."""
    try:
        parsed = parse_resume(_decode(file_base64), filename, as_of=_as_of(as_of))
    except UnsupportedFile as exc:
        raise ValueError(str(exc)) from exc
    return parsed.model_dump(mode="json")


@mcp.tool(name="parse_resume_text")
def parse_resume_text_tool(text: str, as_of: str | None = None) -> dict[str, Any]:
    """Parse resume text that was pasted rather than uploaded."""
    return parse_resume_text(text, as_of=_as_of(as_of)).model_dump(mode="json")


@mcp.tool(name="resume_to_profile")
def resume_to_profile_tool(file_base64: str, candidate_id: str, resume_version_id: str,
                           filename: str | None = None, version_tag: str | None = None,
                           as_of: str | None = None) -> dict[str, Any]:
    """Parse a resume file into a draft candidate profile (P2-3 format) for the candidate to review."""
    try:
        parsed = parse_resume(_decode(file_base64), filename, as_of=_as_of(as_of))
    except UnsupportedFile as exc:
        raise ValueError(str(exc)) from exc
    return to_profile(parsed, candidate_id=candidate_id, resume_version_id=resume_version_id,
                      version_tag=version_tag)


def main() -> None:
    mcp.run()


if __name__ == "__main__":
    main()
