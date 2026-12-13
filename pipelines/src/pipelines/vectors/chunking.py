"""Split job postings and resumes into atomic chunks for dense retrieval.

Two chunk kinds, matching the blueprint's retrieval units:

- `jd_requirement`: one requirement or responsibility line of a job posting.
  Company blurbs, benefits and legal boilerplate are left out, because they
  match every resume equally and add noise to top-K.
- `resume_bullet`: one accomplishment bullet of a resume version.

Chunking is deterministic: the same input always gives the same chunk ids and
content hashes, so re-indexing only embeds text that changed.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Iterable, Sequence
from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field

from pipelines.transform.models import JobPosting


class ChunkKind(StrEnum):
    JD_REQUIREMENT = "jd_requirement"
    RESUME_BULLET = "resume_bullet"


class SectionKind(StrEnum):
    REQUIRED = "required"            # requirements / qualifications / must have
    RESPONSIBILITY = "responsibility"  # what you'll do
    PREFERRED = "preferred"          # nice to have / bonus
    GENERAL = "general"              # untitled or unrecognized header: only its bullets are chunked
    OTHER = "other"                  # about us, benefits, EEO ...: never chunked when sections exist


MAX_CHUNK_CHARS = 600   # ~150 tokens; longer lines are split at sentence ends
MIN_CHUNK_CHARS = 12

_BULLET_RE = re.compile(r"^\s*(?:(?:[-•*▪●◦‣·–]|\d{1,2}[.)])\s+)+")
_SENTENCE_RE = re.compile(r"(?<=[.!?;])\s+(?=[A-Z0-9(\"'])")
_WS_RE = re.compile(r"\s+")

_PREFERRED_RE = re.compile(
    r"\b(?:nice[- ]to[- ]haves?|preferred|bonus(?: points)?|pluses|desirable|good to have|ideally|"
    r"extra credit)\b", re.I)
_REQUIRED_RE = re.compile(
    r"\b(?:requirements?|required|qualifications?|must[- ]haves?|you have|you bring|you(?:'|’)ll need|"
    r"about you|what we(?:'|’)re looking for|who you are|what you(?:'|’)ll bring|"
    r"you might be a fit|you(?:'|’)re a good fit)\b"
    r"|\b(?:skills|experience|background)\s*:?$", re.I)
_RESPONSIBILITY_RE = re.compile(
    r"\b(?:responsibilities|what you(?:'|’)ll do|what you will do|the role|your role|in this role|"
    r"day[- ]to[- ]day|you will|you(?:'|’)ll|duties|key accountabilities|what you(?:'|’)ll work on)\b", re.I)
_OTHER_RE = re.compile(
    r"\b(?:about (?:us|the company|the team|[A-Z][\w&.-]*)|benefits|perks|compensation|salary|pay range|"
    r"equal opportunity|eeo|diversity|accommodations?|why join|our mission|who we are|life at|"
    r"location|work mode|how we work|privacy)\b", re.I)


class Chunk(BaseModel):
    """One embeddable unit. `chunk_id` is stable across runs; `content_hash` changes with the text."""

    model_config = ConfigDict(frozen=True)

    chunk_id: str
    kind: ChunkKind
    doc_id: str = Field(description="posting_key for JDs, resume_version_id for resume bullets.")
    ordinal: int = Field(description="Position within the document, from 0.")
    text: str
    section: SectionKind | None = None
    is_required: bool = True
    metadata: dict[str, str | int | float | bool | None] = Field(default_factory=dict)

    @property
    def content_hash(self) -> str:
        return hashlib.sha256(self.text.encode("utf-8")).hexdigest()


class ResumeBullet(BaseModel):
    """A verified accomplishment bullet, as `mcp-resume-parser` (P2-4) will emit it."""

    model_config = ConfigDict(frozen=True)

    bullet_id: str
    text: str
    experience_id: str | None = None
    company: str | None = None
    title: str | None = None


def chunk_id(kind: ChunkKind, doc_id: str, key: str) -> str:
    """`<doc_id>#<24 hex>`: the doc prefix lets a store list a document's chunks
    (Pinecone serverless `list(prefix=...)`, `LIKE 'doc#%'` on pgvector)."""
    if not doc_id or "#" in doc_id or len(doc_id) > 128:
        raise ValueError(f"doc_id must be 1-128 chars without '#': {doc_id!r}")
    digest = hashlib.sha256("\x1f".join((kind.value, doc_id, key)).encode("utf-8")).hexdigest()
    return f"{doc_id}#{digest[:24]}"


def _norm(text: str) -> str:
    return _WS_RE.sub(" ", text).strip()


def _split_long(text: str, limit: int = MAX_CHUNK_CHARS) -> list[str]:
    """Split at sentence ends, then at word boundaries, so no piece exceeds `limit`."""
    if len(text) <= limit:
        return [text]
    pieces: list[str] = []
    current = ""
    for sentence in _SENTENCE_RE.split(text):
        while len(sentence) > limit:
            cut = sentence.rfind(" ", 0, limit)
            cut = cut if cut > limit // 2 else limit
            if current:
                pieces.append(current)
                current = ""
            pieces.append(sentence[:cut].strip())
            sentence = sentence[cut:].strip()
        if current and len(current) + 1 + len(sentence) > limit:
            pieces.append(current)
            current = sentence
        else:
            current = f"{current} {sentence}".strip()
    if current:
        pieces.append(current)
    return [p for p in pieces if p]


def _header_kind(line: str) -> SectionKind | None:
    """Classify a short non-bullet line as a section header, or None if it isn't one."""
    if not line or len(line) > 80 or _BULLET_RE.match(line):
        return None
    if line.endswith((".", "!", "?", ",")) or len(line.split()) > 10 or line[0].isdigit():
        return None  # a sentence, not a header
    if _PREFERRED_RE.search(line):
        return SectionKind.PREFERRED
    if re.match(r"about you\b", line, re.I):
        return SectionKind.REQUIRED
    if _OTHER_RE.search(line):
        return SectionKind.OTHER
    if _RESPONSIBILITY_RE.search(line):
        return SectionKind.RESPONSIBILITY
    if _REQUIRED_RE.search(line):
        return SectionKind.REQUIRED
    if len(line) <= 60 and (line.endswith(":") or line.istitle() or line.isupper()):
        return SectionKind.GENERAL  # a header we can't place ("Administrative Business Partner (Foundry)")
    return None


def _jd_lines(text: str) -> list[tuple[str, SectionKind, bool]]:
    """(text, section, is_bullet) for every non-empty line, tagged with the header above it."""
    section = SectionKind.GENERAL
    out = []
    for raw in text.splitlines():
        line = raw.strip()
        if not line:
            continue
        header = _header_kind(line)
        if header is not None:
            section = header
            continue
        is_bullet = bool(_BULLET_RE.match(line))
        out.append((_BULLET_RE.sub("", line).strip() if is_bullet else line, section, is_bullet))
    return out


_CHUNKED_SECTIONS = {SectionKind.REQUIRED, SectionKind.RESPONSIBILITY, SectionKind.PREFERRED}


def chunk_job_posting(posting: JobPosting, posting_key: str) -> list[Chunk]:
    """Requirement and responsibility chunks of a posting.

    Lines under requirement / responsibility / nice-to-have headers become one
    chunk each (`is_required` is False under nice-to-have); under a header we
    can't place, only bullet lines are kept. Company blurbs, benefits and EEO
    text are skipped. When that leaves nothing, every bullet line is used, and
    as a last resort the whole description is split at sentence ends.
    """
    lines = _jd_lines(posting.description_text)
    picked = [(t, s) for t, s, bullet in lines
              if s in _CHUNKED_SECTIONS or (s is SectionKind.GENERAL and bullet)]
    if not picked:
        picked = [(t, SectionKind.GENERAL) for t, _, bullet in lines if bullet]
    if not picked:
        picked = [(t, SectionKind.GENERAL) for t, _, _ in lines]

    meta = {
        "source": posting.source.value,
        "company": posting.company,
        "title": posting.title,
    }
    chunks: list[Chunk] = []
    seen: set[str] = set()
    for text, section in picked:
        for piece in _split_long(_norm(text)):
            key = piece.lower()
            if len(piece) < MIN_CHUNK_CHARS or key in seen:
                continue
            seen.add(key)
            chunks.append(Chunk(
                chunk_id=chunk_id(ChunkKind.JD_REQUIREMENT, posting_key, key),
                kind=ChunkKind.JD_REQUIREMENT,
                doc_id=posting_key,
                ordinal=len(chunks),
                text=piece,
                section=section,
                is_required=section is not SectionKind.PREFERRED,
                metadata=meta,
            ))
    return chunks


def parse_resume_bullets(text: str, prefix: str = "b") -> list[ResumeBullet]:
    """Bullet lines of a plain-text resume, numbered `b_0`, `b_1`, ...

    A stopgap until `mcp-resume-parser` (P2-4) returns structured bullets with
    experience ids. Wrapped continuation lines are joined to their bullet.
    """
    bullets: list[str] = []
    in_bullet = False
    for raw in text.splitlines():
        line = raw.strip()
        if not line:
            in_bullet = False
            continue
        if _BULLET_RE.match(line):
            bullets.append(_BULLET_RE.sub("", line).strip())
            in_bullet = True
        elif in_bullet and raw[:1].isspace():
            bullets[-1] = f"{bullets[-1]} {line}"
        else:
            in_bullet = False
    return [ResumeBullet(bullet_id=f"{prefix}_{i}", text=_norm(b)) for i, b in enumerate(bullets) if b]


def chunk_resume_bullets(resume_version_id: str, bullets: Sequence[ResumeBullet] | Iterable[ResumeBullet],
                         *, candidate_id: str | None = None) -> list[Chunk]:
    """One chunk per bullet (long bullets are split, keeping the bullet id in metadata)."""
    chunks: list[Chunk] = []
    for bullet in bullets:
        pieces = _split_long(_norm(bullet.text))
        for part, piece in enumerate(pieces):
            if len(piece) < MIN_CHUNK_CHARS:
                continue
            key = bullet.bullet_id if len(pieces) == 1 else f"{bullet.bullet_id}#{part}"
            chunks.append(Chunk(
                chunk_id=chunk_id(ChunkKind.RESUME_BULLET, resume_version_id, key),
                kind=ChunkKind.RESUME_BULLET,
                doc_id=resume_version_id,
                ordinal=len(chunks),
                text=piece,
                metadata={
                    "bullet_id": bullet.bullet_id,
                    "experience_id": bullet.experience_id,
                    "candidate_id": candidate_id,
                    "company": bullet.company,
                    "title": bullet.title,
                },
            ))
    return chunks
