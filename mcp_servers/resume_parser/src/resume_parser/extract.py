"""Text out of an uploaded resume file: PDF (pypdf), DOCX (stdlib zip + XML) or plain text.

DOCX is read without python-docx (which pulls in lxml): `word/document.xml` is
walked paragraph by paragraph, and list paragraphs (`w:numPr` or a "List" style)
get a "• " prefix so the parser sees them as bullets, as they look on the page.
"""

from __future__ import annotations

import io
import re
import zipfile
from dataclasses import dataclass, field
from enum import StrEnum
from xml.etree import ElementTree as ET

MAX_FILE_BYTES = 10 * 1024 * 1024
MAX_XML_BYTES = 20 * 1024 * 1024  # uncompressed word/document.xml: guards against zip bombs
MAX_PAGES = 20

_W = "{http://schemas.openxmlformats.org/wordprocessingml/2006/main}"
_CONTROL_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")


class FileKind(StrEnum):
    PDF = "pdf"
    DOCX = "docx"
    TEXT = "text"


class UnsupportedFile(ValueError):
    pass


@dataclass
class ExtractedDocument:
    kind: FileKind
    text: str
    pages: int | None = None
    has_tables: bool = False
    warnings: list[str] = field(default_factory=list)


def sniff_kind(data: bytes, filename: str | None = None) -> FileKind:
    name = (filename or "").lower()
    if data.startswith(b"%PDF-"):
        return FileKind.PDF
    if data.startswith(b"PK\x03\x04"):
        if name.endswith((".doc", ".pages", ".odt")):
            raise UnsupportedFile(f"{filename}: only .docx is supported, not this word-processor format")
        return FileKind.DOCX
    if name.endswith((".pdf", ".docx")):
        raise UnsupportedFile(f"{filename}: the file content is not a valid {name.rsplit('.', 1)[-1].upper()}")
    if data.startswith(b"\xd0\xcf\x11\xe0"):
        raise UnsupportedFile("legacy .doc files are not supported; save as .docx or PDF")
    try:
        data.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise UnsupportedFile("unrecognized file: expected PDF, DOCX or UTF-8 text") from exc
    return FileKind.TEXT


def _clean(text: str) -> str:
    text = _CONTROL_RE.sub("", text.replace("\r\n", "\n").replace("\r", "\n"))
    text = text.replace("\u00a0", " ").replace("\u200b", "")
    return "\n".join(line.rstrip() for line in text.split("\n")).strip()


def _extract_pdf(data: bytes) -> ExtractedDocument:
    from pypdf import PdfReader
    from pypdf.errors import PdfReadError

    try:
        reader = PdfReader(io.BytesIO(data))
        if reader.is_encrypted:
            raise UnsupportedFile("the PDF is password-protected")
        pages = reader.pages
        warnings = []
        if len(pages) > MAX_PAGES:
            warnings.append(f"only the first {MAX_PAGES} of {len(pages)} pages were read")
        text = "\n".join(p.extract_text() or "" for p in list(pages)[:MAX_PAGES])
    except PdfReadError as exc:
        raise UnsupportedFile(f"unreadable PDF: {exc}") from exc
    doc = ExtractedDocument(FileKind.PDF, _clean(text), pages=len(pages), warnings=warnings)
    if len(doc.text.split()) < 30:
        doc.warnings.append("almost no text extracted: the PDF may be scanned images (ATS systems can't read it)")
    return doc


def _paragraph_text(p: ET.Element) -> str:
    parts = []
    for node in p.iter():
        if node.tag == f"{_W}t" and node.text:
            parts.append(node.text)
        elif node.tag == f"{_W}tab":
            parts.append("\t")
        elif node.tag in (f"{_W}br", f"{_W}cr"):
            parts.append("\n")
    return "".join(parts)


def _is_list_paragraph(p: ET.Element) -> bool:
    ppr = p.find(f"{_W}pPr")
    if ppr is None:
        return False
    if ppr.find(f"{_W}numPr") is not None:
        return True
    style = ppr.find(f"{_W}pStyle")
    return style is not None and "list" in (style.get(f"{_W}val") or "").lower()


def _extract_docx(data: bytes) -> ExtractedDocument:
    try:
        with zipfile.ZipFile(io.BytesIO(data)) as zf:
            try:
                info = zf.getinfo("word/document.xml")
            except KeyError as exc:
                raise UnsupportedFile("not a Word document (no word/document.xml)") from exc
            if info.file_size > MAX_XML_BYTES:
                raise UnsupportedFile("document.xml is too large")
            xml = zf.read(info)
    except zipfile.BadZipFile as exc:
        raise UnsupportedFile(f"unreadable DOCX: {exc}") from exc
    if b"<!DOCTYPE" in xml[:2048] or b"<!ENTITY" in xml:
        raise UnsupportedFile("DOCX contains DTD/entity declarations; refusing to parse")
    root = ET.fromstring(xml)
    body = root.find(f"{_W}body")
    lines: list[str] = []
    has_tables = False
    for p in (body if body is not None else root).iter(f"{_W}p"):
        text = _paragraph_text(p).strip()
        if not text:
            lines.append("")
            continue
        lines.append(f"• {text}" if _is_list_paragraph(p) else text)
    if root.find(f".//{_W}tbl") is not None:
        has_tables = True
    doc = ExtractedDocument(FileKind.DOCX, _clean("\n".join(lines)), has_tables=has_tables)
    if has_tables:
        doc.warnings.append("the document uses tables; many ATS parsers read table cells out of order")
    return doc


def extract_text(data: bytes, filename: str | None = None) -> ExtractedDocument:
    """Plain text of a resume file. Raises UnsupportedFile for anything else."""
    if not data:
        raise UnsupportedFile("empty file")
    if len(data) > MAX_FILE_BYTES:
        raise UnsupportedFile(f"file is larger than {MAX_FILE_BYTES // (1024 * 1024)} MB")
    kind = sniff_kind(data, filename)
    if kind is FileKind.PDF:
        return _extract_pdf(data)
    if kind is FileKind.DOCX:
        return _extract_docx(data)
    return ExtractedDocument(FileKind.TEXT, _clean(data.decode("utf-8")))
