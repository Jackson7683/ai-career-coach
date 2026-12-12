"""Turn ATS HTML into clean plain text using only the standard library."""

from __future__ import annotations

import html
import re
import unicodedata
from html.parser import HTMLParser

_BLOCK_TAGS = {
    "p", "div", "br", "li", "ul", "ol", "h1", "h2", "h3", "h4", "h5", "h6",
    "tr", "table", "section", "article", "header", "footer", "blockquote", "pre", "hr",
}
_DROP_TAGS = {"script", "style", "noscript", "template", "iframe", "object", "embed", "svg", "head"}


class _TextExtractor(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.parts: list[str] = []
        self._drop_depth = 0

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag in _DROP_TAGS:
            self._drop_depth += 1
        elif tag in _BLOCK_TAGS:
            self.parts.append("\n")
            if tag == "li":
                self.parts.append("- ")

    def handle_endtag(self, tag: str) -> None:
        if tag in _DROP_TAGS:
            self._drop_depth = max(0, self._drop_depth - 1)
        elif tag in _BLOCK_TAGS:
            self.parts.append("\n")

    def handle_data(self, data: str) -> None:
        if not self._drop_depth:
            self.parts.append(data)


def _clean_text(text: str) -> str:
    text = unicodedata.normalize("NFKC", text)
    # Drop control and zero-width/format characters (keeps \n and \t).
    text = "".join(
        ch for ch in text
        if ch in "\n\t" or unicodedata.category(ch) not in {"Cc", "Cf", "Co", "Cs"}
    )
    text = text.replace("\t", " ")
    lines = [re.sub(r"[  ]+", " ", line).strip() for line in text.split("\n")]
    text = "\n".join(lines)
    text = re.sub(r"\n{3,}", "\n\n", text)
    text = re.sub(r"^- *$\n?", "", text, flags=re.MULTILINE)
    text = re.sub(r"\n{2,}(?=- )", "\n", text)  # keep bullet lists tight
    return text.strip()


def html_to_text(raw: str | None) -> str:
    """Convert (possibly entity-escaped) HTML to normalized plain text."""
    if not raw:
        return ""
    # Greenhouse returns HTML that is itself entity-escaped (&lt;p&gt;...). Unescape until stable.
    for _ in range(3):
        if "&lt;" not in raw and "&gt;" not in raw:
            break
        raw = html.unescape(raw)
    parser = _TextExtractor()
    parser.feed(raw)
    parser.close()
    return _clean_text("".join(parser.parts))


def clean_plain_text(raw: str | None) -> str:
    """Normalize text that is already plain (PDF text, ATS *Plain fields)."""
    return _clean_text(raw or "")
