"""SHA-256 fingerprints for job posting deduplication.

The fingerprint is `sha256([Company] + [Normalized Job Title] + [Cleaned Description Text])`
(docs/BLUEPRINT.md, "Deduplication Architecture"). The source (Greenhouse, manual URL, ...)
is deliberately left out, so the same job reached through two routes deduplicates too.

Normalization only removes noise that does not change meaning: case, Unicode width
forms, punctuation, whitespace, legal suffixes on company names and common title
abbreviations. Any real wording change in the description gives a new fingerprint.
"""

from __future__ import annotations

import hashlib
import re
import unicodedata

from pipelines.transform.models import JobPosting

FINGERPRINT_VERSION = "v1"

# Keep + and # so "C++" / "C#" stay distinct from "C".
_PUNCT = re.compile(r"[^\w\s+#]", flags=re.UNICODE)
_SPACE = re.compile(r"\s+")
_LEGAL_SUFFIX = re.compile(
    r"(?:\s+(?:inc|incorporated|llc|l l c|ltd|limited|corp|corporation|co|company|gmbh|plc|ag|sa|bv|pty))+$"
)
_TITLE_ABBREVIATIONS = {
    "sr": "senior",
    "snr": "senior",
    "jr": "junior",
    "jnr": "junior",
    "mgr": "manager",
    "eng": "engineer",
    "engr": "engineer",
    "dev": "developer",
    "swe": "software engineer",
    "assoc": "associate",
    "dir": "director",
    "vp": "vice president",
}


def _base_normalize(value: str | None) -> str:
    value = unicodedata.normalize("NFKC", value or "").casefold()
    # Drop format characters (zero-width spaces, BOMs, Unicode tag characters).
    value = "".join(ch for ch in value if unicodedata.category(ch) != "Cf")
    value = _PUNCT.sub(" ", value)
    return _SPACE.sub(" ", value).strip()


def normalize_company(company: str | None) -> str:
    return _LEGAL_SUFFIX.sub("", _base_normalize(company)).strip()


def normalize_title(title: str | None) -> str:
    words = _base_normalize(title).split(" ")
    return " ".join(_TITLE_ABBREVIATIONS.get(word, word) for word in words if word)


def normalize_description(text: str | None) -> str:
    return _base_normalize(text)


def fingerprint_parts(company: str | None, title: str | None, description: str | None) -> str:
    """Hex SHA-256 over the normalized company, title and description."""
    payload = "\x1f".join(
        [FINGERPRINT_VERSION, normalize_company(company), normalize_title(title), normalize_description(description)]
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def fingerprint_posting(posting: JobPosting) -> str:
    """Fingerprint a posting. Falls back to the board slug when the company name is missing."""
    return fingerprint_parts(posting.company or posting.board, posting.title, posting.description_text)
