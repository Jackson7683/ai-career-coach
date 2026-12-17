"""Turn a `ParsedResume` into a draft P2-3 candidate profile (the JSON `api.graph.CandidateProfile` reads).

The draft is not verified: the candidate reviews it (fix roles, drop bullets, add
exclusions and a goal) before `npm run graph:candidate` loads it. What the profile
format has no field for (education, listed skills, certifications, parse warnings)
goes under `_`-prefixed keys, which the loader ignores.
"""

from __future__ import annotations

from typing import Any

from resume_parser.parse import ParsedResume

MIN_BULLET_CHARS = 12  # the profile format's minimum


def _company_label(company: str | None, clients: list[str]) -> str:
    """Staffing / consulting employers keep their clients in the label: 'Acme Inc. (clients: X; Y)'."""
    name = company or "(company not recognized: please fill in)"
    if clients:
        name += f" ({'client' if len(clients) == 1 else 'clients'}: {'; '.join(clients)})"
    return name[:200]


def to_profile(parsed: ParsedResume, *, candidate_id: str, resume_version_id: str,
               version_tag: str | None = None, created_at: str | None = None) -> dict[str, Any]:
    experiences = []
    dropped: list[str] = []
    for exp in parsed.experiences:
        bullets = [
            {"id": b.id, "text": b.text, "skills": [{"skill": s} for s in b.skills]}
            for b in exp.bullets if len(b.text) >= MIN_BULLET_CHARS
        ]
        if not bullets:
            dropped.append(exp.header or exp.id)
            continue
        experiences.append({
            "id": exp.id,
            "company": _company_label(exp.company, exp.clients),
            "role": exp.role or "(role not recognized: please fill in)",
            "start_date": exp.start_date.isoformat() if exp.start_date else None,
            "end_date": exp.end_date.isoformat() if exp.end_date and not exp.is_current else None,
            "tenure_months": exp.tenure_months,
            "bullets": bullets,
        })
    notes = list(parsed.warnings) + [f"left out (no usable bullets): {h}" for h in dropped]
    return {
        "_comment": "Draft from mcp-resume-parser. Review every line, add excludes and a goal, "
                    "then load it with npm run graph:candidate.",
        "_parse_warnings": notes,
        "_parse_confidence": parsed.confidence,
        "_education": [e.model_dump(mode="json") for e in parsed.education],
        "_skills_listed": parsed.skills_listed,
        "_certifications_listed": parsed.certifications,
        "candidate": {"id": candidate_id},
        "resume_version": {"id": resume_version_id, "version_tag": version_tag, "created_at": created_at},
        "experiences": experiences,
        "credentials": [],
        "excludes": [],
    }
