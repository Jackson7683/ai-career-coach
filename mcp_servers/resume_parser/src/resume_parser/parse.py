"""Deterministic resume structure: sections, experiences with dates and bullets, education, skills.

No model calls: the same text always gives the same JSON. Layouts the rules can't read
show up in `warnings` and a lower `confidence`, so the API can fall back to a light LLM
pass (api_surface: "invoke lightweight LLM only for malformed layouts").

Contact details are never copied out: only whether an email / phone / profile link is
present (an ATS check). Bullet skills are tagged with the same seed vocabulary the
ingestion pipeline uses for job postings (`pipelines.transform.enrich.match_skills`).
"""

from __future__ import annotations

import re
from collections.abc import Callable
from datetime import date
from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field

from resume_parser.extract import ExtractedDocument, FileKind


class Section(StrEnum):
    SUMMARY = "summary"
    EXPERIENCE = "experience"
    EDUCATION = "education"
    SKILLS = "skills"
    CERTIFICATIONS = "certifications"
    PROJECTS = "projects"
    OTHER = "other"


_HEADINGS: dict[Section, tuple[str, ...]] = {
    Section.SUMMARY: ("summary", "professional summary", "profile", "professional profile", "objective",
                      "career objective", "about me", "executive summary", "career summary"),
    Section.EXPERIENCE: ("experience", "work experience", "professional experience", "employment history",
                         "work history", "employment", "career history", "relevant experience",
                         "professional background", "experience highlights", "clinical experience"),
    Section.EDUCATION: ("education", "education and training", "academic background", "academic history",
                        "education & training", "qualifications"),
    Section.SKILLS: ("skills", "technical skills", "core competencies", "key skills", "competencies",
                     "areas of expertise", "skills & tools", "skills and tools", "technologies", "tools",
                     "skills summary", "core skills", "expertise"),
    Section.CERTIFICATIONS: ("certifications", "certificates", "licenses", "licenses and certifications",
                             "licenses & certifications", "certifications & licenses", "credentials"),
    Section.PROJECTS: ("projects", "selected projects", "personal projects", "key projects"),
    Section.OTHER: ("awards", "honors", "publications", "volunteer", "volunteering", "volunteer experience",
                    "interests", "languages", "references", "activities", "leadership", "patents",
                    "speaking", "affiliations", "memberships", "additional information", "additional",
                    "other", "miscellaneous"),
}
_HEADING_LOOKUP = {h: s for s, names in _HEADINGS.items() for h in names}

_BULLET_RE = re.compile(r"^\s*(?:[-•*▪●◦‣·–—➢►✓o]|\d{1,2}[.)])\s+")
_MONTHS = {m: i for i, names in enumerate(
    [("jan", "january"), ("feb", "february"), ("mar", "march"), ("apr", "april"), ("may",), ("jun", "june"),
     ("jul", "july"), ("aug", "august"), ("sep", "sept", "september"), ("oct", "october"),
     ("nov", "november"), ("dec", "december")], start=1) for m in names}
_MONTH_ALT = "|".join(sorted(_MONTHS, key=len, reverse=True))
_POINT = rf"(?:(?:{_MONTH_ALT})\.?\s+\d{{4}}|\d{{1,2}}/\d{{4}}|\d{{4}}-\d{{2}}|\d{{4}})"
_PRESENT = r"(?:present|current|now|today|ongoing|(?:till|until|up\s+to|to)\s+(?:date|now|present)|date)\b"
_RANGE_RE = re.compile(rf"(?P<start>{_POINT})\s*(?:-|–|—|to|until)\s*(?P<end>{_POINT}|{_PRESENT})", re.IGNORECASE)
_SINGLE_RE = re.compile(rf"(?<![\d/])(?P<point>{_POINT})(?![\d/])", re.IGNORECASE)
_LOCATION_RE = re.compile(
    r"^(?:remote|hybrid|on-?site|[A-Z][a-zA-Z.'\- ]+,\s*(?:[A-Z]{2}|[A-Z][a-z]+)(?:,\s*[A-Z][a-zA-Z ]+)?)$")
_SPLIT_RE = re.compile(r"\s+[|•·]\s+|\s+[–—-]\s+|\t+|\s{3,}")
_ROLE_WORDS = re.compile(
    r"\b(?:engineer|developer|manager|director|analyst|nurse|rn|vp|vice president|lead|head|chief|cto|ceo|cfo|"
    r"coo|officer|specialist|coordinator|consultant|intern|architect|scientist|designer|administrator|"
    r"associate|technician|supervisor|president|founder|co-founder|programmer|accountant|controller|"
    r"advisor|adviser|assistant|representative|teacher|instructor|professor|researcher|owner|partner|"
    r"principal|staff|senior|junior|sr\.?|jr\.?|executive|agent|clerk|driver|operator|therapist|pharmacist|"
    r"physician|counselor|editor|writer|strategist|planner|buyer|recruiter|trader|underwriter|auditor|"
    r"barista|cashier|server|cook|chef|bartender|mechanic|electrician|carpenter|plumber|welder|"
    r"paralegal|attorney|lawyer|caregiver|aide|cna|lpn|paramedic|emt|dispatcher|merchandiser|"
    r"associate|teller|banker|investigator|inspector|machinist|foreman|superintendent)\b",
    re.IGNORECASE,
)
_DEGREE_RE = re.compile(
    r"\b(?:b\.?\s?s\.?c?|b\.?\s?a\.?|b\.?\s?eng|bsn|m\.?\s?s\.?c?|m\.?\s?a\.?|m\.?\s?eng|mba|ph\.?\s?d|"
    r"m\.?\s?d\.?|j\.?\s?d\.?|bachelor(?:'s)?|master(?:'s)?|doctor(?:ate)?|associate(?:'s)? degree|"
    r"diploma|certificate|a\.?\s?a\.?s?)\b",
    re.IGNORECASE,
)
_EMAIL_RE = re.compile(r"[\w.+-]+@[\w-]+\.[\w.-]+")
_PHONE_RE = re.compile(r"(?:\+?\d{1,3}[\s.-]?)?\(?\d{3}\)?[\s.-]?\d{3}[\s.-]?\d{4}\b")
_LINK_RE = re.compile(r"\b(?:linkedin\.com/in/|github\.com/|https?://)\S+", re.IGNORECASE)
_COMPANY_SUFFIX_RE = re.compile(r"^(?:inc|llc|ltd|llp|corp|co|plc|gmbh|s\.?a|pte|lp)\.?$", re.IGNORECASE)
# "Acme Staffing Inc. Boston, MA" or "Acme.Inc New York, NY": a company name glued to a right-aligned location.
_COMPANY_THEN_LOCATION_RE = re.compile(
    r"^(?P<company>.*?\b(?:inc|llc|ltd|llp|corp|corporation|co|plc|gmbh|pte|lp)\.?)\s+"
    r"(?P<location>[A-Z][a-zA-Z.'\- ]+,\s*(?:[A-Z]{2}|[A-Z][a-z]+))$", re.IGNORECASE)
_CLIENT_RE = re.compile(r"^\s*clients?\s*:\s*(?P<client>.+?)\s*$", re.IGNORECASE)
_LABEL_RE = re.compile(r"^\s*(?P<label>[A-Za-z][\w &/+.-]{0,30}?)\s*:\s*(?P<value>.*)$")
_SKILL_LABELS = {"skills", "technical skills", "technologies", "technology", "tech stack", "tools", "tooling",
                 "languages", "programming languages", "frameworks", "platforms", "databases", "core skills",
                 "key skills", "competencies", "core competencies", "expertise", "ai", "ml", "ai/ml", "cloud",
                 "data", "devops", "libraries", "software"}
_CERT_LINE_RE = re.compile(r"\b(?:certified|certification|certificate|licen[cs]e[d]?)\b", re.IGNORECASE)
_TERMINAL = (".", "!", "?", ";")
_SKILL_SPLIT_RE = re.compile(r"\s*(?:,|;|\||•|·|/(?=\s)|\s{2,})\s*")


class Contact(BaseModel):
    """Only presence flags: contact values never leave the parser."""

    has_email: bool = False
    has_phone: bool = False
    has_link: bool = False


class ParsedBullet(BaseModel):
    model_config = ConfigDict(frozen=True)

    id: str
    text: str
    skills: list[str] = Field(default_factory=list)


class ParsedExperience(BaseModel):
    id: str
    company: str | None = None
    role: str | None = None
    location: str | None = None
    start_date: date | None = None
    end_date: date | None = None
    is_current: bool = False
    tenure_months: int | None = None
    clients: list[str] = Field(default_factory=list)  # "Client: X (contract)" lines under a staffing employer
    header: str = ""  # the raw header line(s), for review
    bullets: list[ParsedBullet] = Field(default_factory=list)


class ParsedEducation(BaseModel):
    institution: str | None = None
    degree: str | None = None
    end_date: date | None = None
    raw: str


class ParsedResume(BaseModel):
    source_kind: FileKind
    pages: int | None = None
    word_count: int = 0
    sections: list[Section] = Field(default_factory=list)  # in document order
    unrecognized_headings: list[str] = Field(default_factory=list)
    contact: Contact = Field(default_factory=Contact)
    summary: str | None = None
    experiences: list[ParsedExperience] = Field(default_factory=list)
    education: list[ParsedEducation] = Field(default_factory=list)
    skills_listed: list[str] = Field(default_factory=list)
    certifications: list[str] = Field(default_factory=list)
    has_tables: bool = False
    warnings: list[str] = Field(default_factory=list)
    confidence: float = 0.0  # 0..1: how much of the layout the rules could read

    @property
    def bullets(self) -> list[ParsedBullet]:
        return [b for e in self.experiences for b in e.bullets]

    def all_text(self) -> str:
        """Everything an ATS indexes: summary, roles, companies, bullets, skills and certifications."""
        parts = [self.summary or ""]
        for e in self.experiences:
            parts += [e.role or "", e.company or "", *(b.text for b in e.bullets)]
        parts += self.skills_listed + self.certifications + [ed.raw for ed in self.education]
        return "\n".join(p for p in parts if p)


# --- helpers ----------------------------------------------------------------------


def _norm_heading(line: str) -> str:
    return re.sub(r"[^a-z& ]", "", line.lower().replace(":", "")).strip()


def heading_of(line: str) -> tuple[Section | None, bool]:
    """(section, looks_like_heading). A known heading maps to its section; an unknown
    short all-caps line counts as a heading of an unrecognized section."""
    stripped = line.strip().rstrip(":").strip()
    if not stripped or len(stripped) > 45 or _BULLET_RE.match(line) or _RANGE_RE.search(stripped):
        return None, False
    key = _norm_heading(stripped)
    if key in _HEADING_LOOKUP:
        return _HEADING_LOOKUP[key], True
    letters = [c for c in stripped if c.isalpha()]
    if len(letters) >= 4 and all(c.isupper() for c in letters) and len(stripped.split()) <= 4:
        return None, True
    return None, False


def _parse_point(raw: str, *, end: bool = False) -> date | None:
    raw = raw.strip().lower().rstrip(".")
    if m := re.fullmatch(rf"({_MONTH_ALT})\.?\s+(\d{{4}})", raw):
        return date(int(m[2]), _MONTHS[m[1]], 1)
    if m := re.fullmatch(r"(\d{1,2})/(\d{4})", raw):
        month = int(m[1])
        return date(int(m[2]), month, 1) if 1 <= month <= 12 else None
    if m := re.fullmatch(r"(\d{4})-(\d{2})", raw):
        month = int(m[2])
        return date(int(m[1]), month, 1) if 1 <= month <= 12 else None
    if re.fullmatch(r"\d{4}", raw):
        year = int(raw)
        return date(year, 12 if end else 1, 1) if 1950 <= year <= 2100 else None
    return None


def _months_between(start: date, end: date) -> int:
    return max(0, (end.year - start.year) * 12 + end.month - start.month + 1)


def _split_parts(text: str) -> list[str]:
    text = text.strip(" ,|–—-\t")
    if " at " in text and not _SPLIT_RE.search(text):
        role, _, company = text.partition(" at ")
        return [role.strip(), company.strip()]
    parts = []
    for piece in _SPLIT_RE.split(text):
        piece = piece.strip(" ,|")
        if not piece:
            continue
        if ", " in piece and not _LOCATION_RE.match(piece):
            # "Role, Company" or "Degree, School": split, but keep "Acme, Inc." and "Austin, TX" whole.
            subs = [x.strip() for x in piece.split(", ") if x.strip()]
            merged: list[str] = []
            for x in subs:
                if merged and (_COMPANY_SUFFIX_RE.match(x) or (re.fullmatch(r"[A-Z]{2}", x) and len(merged[-1]) < 25)):
                    merged[-1] = f"{merged[-1]}, {x}"
                else:
                    merged.append(x)
            parts.extend(merged)
        else:
            parts.append(piece)
    return parts


def _client_name(line: str) -> str | None:
    """'Client: Acme Corp (contract) Austin, TX' -> 'Acme Corp (contract)'."""
    m = _CLIENT_RE.match(line)
    if not m:
        return None
    name = m["client"]
    loc = re.search(r"\s+[A-Z][a-zA-Z.'\- ]*,\s*(?:[A-Z]{2}|[A-Z][a-z]+)$", name)
    if loc and (")" in name[: loc.start()] or len(name[: loc.start()].split()) >= 2):
        name = name[: loc.start()]
    return name.strip(" ,") or None


def _assign_header(exp: ParsedExperience, lines: list[str], as_of: date | None) -> None:
    exp.header = " / ".join(lines)
    parts: list[str] = []
    for line in lines:
        if client := _client_name(line):
            exp.clients.append(client)
            continue
        m = _RANGE_RE.search(line)
        if m and exp.start_date is None:
            exp.start_date = _parse_point(m["start"])
            if re.fullmatch(_PRESENT, m["end"], re.IGNORECASE):
                exp.is_current = True
            else:
                exp.end_date = _parse_point(m["end"], end=True)
            line = (line[: m.start()] + " " + line[m.end():]).strip()
        elif exp.start_date is None and (single := _SINGLE_RE.search(line)) and len(line) < 60:
            exp.start_date = exp.end_date = _parse_point(single["point"])
            line = (line[: single.start()] + " " + line[single.end():]).strip()
        line = re.sub(r"\(\s*\)", "", line).strip(" ,|–—-")
        if line:
            parts.extend(_split_parts(line))
    split_parts: list[str] = []
    for p in parts:
        if (m := _COMPANY_THEN_LOCATION_RE.match(p)) and not _ROLE_WORDS.search(m["company"]):
            split_parts += [m["company"].strip(), m["location"].strip()]
        else:
            split_parts.append(p)
    rest = []
    for p in split_parts:
        if exp.location is None and _LOCATION_RE.match(p):
            exp.location = p
        else:
            rest.append(p)
    roles = [p for p in rest if _ROLE_WORDS.search(p)]
    if roles:
        exp.role = roles[0]
        others = [p for p in rest if p is not roles[0]]
        exp.company = others[0] if others else None
    elif rest:
        exp.company = rest[0]
        exp.role = rest[1] if len(rest) > 1 else None
    end = exp.end_date or (as_of if exp.is_current else None)
    if exp.start_date and end:
        exp.tenure_months = _months_between(exp.start_date, end)


def _clear_continuation(line: str, previous_bullet: str) -> bool:
    """A wrapped bullet's tail: the bullet is unfinished and this line starts lower-case.
    Holds even when the next line is a dated job header (the tail of a role's last bullet)."""
    return (line[:1].islower() and not previous_bullet.rstrip().endswith(_TERMINAL)
            and not _RANGE_RE.search(line) and not heading_of(line)[1])


def _looks_like_continuation(line: str, previous_bullet: str) -> bool:
    if _RANGE_RE.search(line) or heading_of(line)[1] or _CLIENT_RE.match(line):
        return False
    if line[:1].islower() or line[:1].isdigit() or line[:1] in "(&%$":
        return True
    return not previous_bullet.rstrip().endswith(_TERMINAL)


# --- main -------------------------------------------------------------------------


def parse_resume_text(
    doc: ExtractedDocument | str,
    *,
    as_of: date | None = None,
    skill_matcher: Callable[[str], dict[str, int]] | None = None,
) -> ParsedResume:
    """Structure a resume's text. `as_of` gives current jobs a tenure (left None without it,
    so the output doesn't change with the calendar). `skill_matcher` tags bullets
    (default: the ingestion pipeline's seed vocabulary)."""
    if isinstance(doc, str):
        doc = ExtractedDocument(FileKind.TEXT, doc)
    if skill_matcher is None:
        from pipelines.transform.enrich import match_skills as skill_matcher
    lines = doc.text.split("\n")
    out = ParsedResume(source_kind=doc.kind, pages=doc.pages, word_count=len(doc.text.split()),
                       has_tables=doc.has_tables, warnings=list(doc.warnings))
    out.contact = Contact(has_email=bool(_EMAIL_RE.search(doc.text)), has_phone=bool(_PHONE_RE.search(doc.text)),
                          has_link=bool(_LINK_RE.search(doc.text)))

    # 1. Split into sections.
    blocks: list[tuple[Section | None, list[str]]] = [(None, [])]  # None = preamble (name, contact)
    for line in lines:
        section, is_heading = heading_of(line)
        if is_heading and section is None and not out.sections:
            is_heading = False  # an all-caps line before any known heading is the name / title banner
        if is_heading:
            if section is None:
                out.unrecognized_headings.append(line.strip().rstrip(":"))
                section = Section.OTHER
            blocks.append((section, []))
            if section not in out.sections:
                out.sections.append(section)
        else:
            blocks[-1][1].append(line)
    if Section.EXPERIENCE not in out.sections:
        # No headings at all: treat the whole text as experience, the most useful guess.
        if not out.sections:
            blocks = [(Section.EXPERIENCE, lines)]
        out.warnings.append("no experience heading found" + (
            "; read the whole text as experience" if blocks[0][0] is Section.EXPERIENCE else ""))

    # 2. Read each section.
    summary: list[str] = []
    for section, body in blocks:
        content = [ln for ln in body if ln.strip()]
        if section is Section.SUMMARY:
            prose, skills = _split_summary(content)
            summary += prose
            out.skills_listed += skills
        elif section is Section.EXPERIENCE:
            _parse_experience(content, out, as_of)
        elif section is Section.EDUCATION:
            _parse_education(content, out)
        elif section is Section.SKILLS:
            for ln in content:
                ln = _BULLET_RE.sub("", ln)
                if ":" in ln and len(ln.split(":", 1)[0]) <= 30:
                    ln = ln.split(":", 1)[1]
                out.skills_listed += _split_skill_list(ln)
        elif section is Section.CERTIFICATIONS:
            out.certifications += [_BULLET_RE.sub("", ln).strip() for ln in content]
        elif section is Section.OTHER:
            # "Additional" / "Other" sections often hold the certifications.
            out.certifications += [_BULLET_RE.sub("", ln).strip() for ln in content
                                   if _CERT_LINE_RE.search(ln) and len(ln.strip()) <= 120]
    out.summary = " ".join(summary) or None
    out.skills_listed = list(dict.fromkeys(out.skills_listed))

    # 3. Number ids and tag skills, in document order.
    n = 0
    for i, exp in enumerate(out.experiences, start=1):
        exp.id = f"exp_{i}"
        tagged = []
        for b in exp.bullets:
            n += 1
            tagged.append(ParsedBullet(id=f"b_{n}", text=b.text, skills=list(skill_matcher(b.text))))
        exp.bullets = tagged

    _score_confidence(out)
    return out


def _split_skill_list(text: str) -> list[str]:
    """'Java (Spring Boot, Vert.x), Python' -> ['Java', 'Spring Boot', 'Vert.x', 'Python']."""
    text = re.sub(r"\s*[()]\s*", ", ", text)
    return [s.strip(" .") for s in _SKILL_SPLIT_RE.split(text) if 1 <= len(s.strip(" .")) <= 50]


def _split_summary(content: list[str]) -> tuple[list[str], list[str]]:
    """Summary text vs. labelled skill lists inside it ("Technologies: Java, Python, ...").

    A labelled block runs until the next "Label:" line. It counts as skills when the label is a
    known skills label or the value reads as a list (3+ comma items of at most 3 words each)."""
    blocks: list[tuple[str | None, list[str]]] = []
    for raw in content:
        line = _BULLET_RE.sub("", raw).strip()
        m = _LABEL_RE.match(line)
        if m and len(m["label"].split()) <= 3:
            blocks.append((m["label"].strip().lower(), [m["value"]]))
        elif blocks:
            blocks[-1][1].append(line)
        else:
            blocks.append((None, [line]))
    prose: list[str] = []
    skills: list[str] = []
    for label, lines in blocks:
        text = " ".join(x for x in lines if x)
        items = _split_skill_list(text)
        listy = len(items) >= 3 and sum(len(i.split()) <= 3 for i in items) / len(items) >= 0.8
        if label is not None and (label in _SKILL_LABELS or listy):
            skills += items
        else:
            prose.append(text)
    return prose, skills


def _parse_experience(content: list[str], out: ParsedResume, as_of: date | None) -> None:
    header: list[str] = []
    current: ParsedExperience | None = None
    pending_bullets: list[str] = []
    orphan = 0

    def flush_header() -> None:
        nonlocal current, header
        if header:
            current = ParsedExperience(id="")
            _assign_header(current, header, as_of)
            out.experiences.append(current)
            header = []

    for idx, raw in enumerate(content):
        line = raw.strip()
        nxt = content[idx + 1] if idx + 1 < len(content) else ""
        if _BULLET_RE.match(raw):
            flush_header()
            text = _BULLET_RE.sub("", raw).strip()
            if current is None:
                orphan += 1
                pending_bullets.append(text)
            else:
                current.bullets.append(ParsedBullet(id="", text=text))
        elif current is not None and current.bullets and not header and _CLIENT_RE.match(line):
            # "Client: X" between bullets: the same employer, a new client engagement.
            if client := _client_name(line):
                current.clients.append(client)
        elif current is not None and current.bullets and not header \
                and (_clear_continuation(line, current.bullets[-1].text)
                     or (not (_RANGE_RE.search(nxt) and not _BULLET_RE.match(nxt))
                         and _looks_like_continuation(line, current.bullets[-1].text))):
            last = current.bullets[-1]
            current.bullets[-1] = ParsedBullet(id="", text=f"{last.text} {line}")
        else:
            if header and _RANGE_RE.search(" ".join(header)) and _RANGE_RE.search(line):
                flush_header()  # a second dated header line starts another role (no bullets between)
            header.append(line)
            if len(header) > 3 and current is not None:
                # Paragraph-style experience text: keep it as one bullet of the open role.
                current.bullets.append(ParsedBullet(id="", text=" ".join(header)))
                header = []
    flush_header()
    if pending_bullets:
        out.experiences.insert(0, ParsedExperience(id="", header="(no job header found)",
                                                   bullets=[ParsedBullet(id="", text=t) for t in pending_bullets]))
        out.warnings.append(f"{orphan} bullet(s) appear before any job header")
    for exp in out.experiences:
        if not exp.bullets:
            out.warnings.append(f"no bullets under '{exp.header}'")
        if exp.start_date is None:
            out.warnings.append(f"no dates found for '{exp.header}'")
        if exp.role is None or exp.company is None:
            out.warnings.append(f"could not tell role and company apart in '{exp.header}'")


_SCHOOL_RE = re.compile(r"\b(?:university|college|institute|school|academy|polytechnic|tech)\b", re.IGNORECASE)
_TRAILING_LOCATION_RE = re.compile(r",\s*(?:[A-Z]{2}|[A-Z][a-z]+)$")


def _parse_education(content: list[str], out: ParsedResume) -> None:
    entry: list[str] = []  # one item per source line (bullets kept only in `raw`)
    details: list[str] = []

    def flush() -> None:
        if not entry:
            return
        text = " ".join(entry + details)
        ed = ParsedEducation(raw=text)
        head = " | ".join(entry)  # line breaks are field breaks
        points = [m["end"] for m in _RANGE_RE.finditer(head)] or [m["point"] for m in _SINGLE_RE.finditer(head)]
        if points and not re.fullmatch(_PRESENT, points[-1], re.IGNORECASE):
            ed.end_date = _parse_point(points[-1], end=True)
        cleaned = _SINGLE_RE.sub(" ", _RANGE_RE.sub(" ", head))
        parts: list[str] = []
        for p in _split_parts(cleaned):
            if _LOCATION_RE.match(p) and _SCHOOL_RE.search(p):
                p = _TRAILING_LOCATION_RE.sub("", p).strip()  # "Example Tech Springfield, IL"
            elif _LOCATION_RE.match(p):
                continue
            if p:
                parts.append(p)
        idx = next((i for i, p in enumerate(parts) if _DEGREE_RE.search(p)), None)
        if idx is not None:
            degree = parts[idx]
            nxt = parts[idx + 1] if idx + 1 < len(parts) else None
            # "MS, Mechanical Engineering" was split on the comma: put the field back.
            if len(degree) <= 6 and nxt and not _SCHOOL_RE.search(nxt) and not any(c.isdigit() for c in nxt):
                degree = f"{degree}, {nxt}"
                parts.pop(idx + 1)
            ed.degree = degree
            parts.pop(idx)
        ed.institution = next((p for p in parts if _SCHOOL_RE.search(p)), parts[0] if parts else None)
        out.education.append(ed)
        entry.clear()
        details.clear()

    for raw in content:
        is_bullet = bool(_BULLET_RE.match(raw))
        line = _BULLET_RE.sub("", raw).strip()
        if is_bullet and entry:
            details.append(line)  # coursework, publications, honors
            continue
        dated = bool(_RANGE_RE.search(line))
        has_school = any(_SCHOOL_RE.search(e) for e in entry)
        has_degree = any(_DEGREE_RE.search(e) for e in entry)
        starts_new = bool(_DEGREE_RE.search(line)) or bool(_SCHOOL_RE.search(line))
        if entry and (dated and (has_school or has_degree) or (starts_new and has_school and has_degree)):
            flush()
        entry.append(line)
    flush()


def _score_confidence(out: ParsedResume) -> None:
    exps = out.experiences
    checks = [
        Section.EXPERIENCE in out.sections,
        bool(exps),
        bool(exps) and all(e.bullets for e in exps),
        bool(exps) and sum(e.start_date is not None for e in exps) / len(exps) >= 0.8,
        bool(exps) and sum(e.role is not None and e.company is not None for e in exps) / len(exps) >= 0.8,
        out.word_count >= 100,
    ]
    out.confidence = round(sum(checks) / len(checks), 3)
