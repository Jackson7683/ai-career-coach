"""Verified candidate profile (P2-3): the file format and its offline checks.

A profile is one JSON file per candidate and resume version, holding only facts the
candidate has confirmed: jobs (`Experience`), their `ResumeBullet`s and the skills each
bullet demonstrates, credentials, hard `EXCLUDES` boundaries and an abstract
`CareerGoal`. `api.graph.candidate.load_candidate` writes it into Graph 3.

Inferred preferences (saved / skipped jobs, salary filters) never go here: they live in
`api.graph.signals` until the candidate confirms them.

The fictional `ontology/candidates/example_candidate.json` shows every field. Real
profiles go in `ontology/candidates/private/`, which git ignores.
"""

from __future__ import annotations

import json
from datetime import date
from enum import StrEnum
from pathlib import Path
from typing import Annotated, Self

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    field_validator,
    model_validator,
)

from api.graph.schema import REPO_ROOT

CANDIDATES_DIR = REPO_ROOT / "ontology" / "candidates"
EXAMPLE_PROFILE_PATH = CANDIDATES_DIR / "example_candidate.json"

Id = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=128, pattern=r"^[^#\s]+$")]
Name = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=200)]
Weight = Annotated[float, Field(ge=0.0, le=1.0)]


class GoalMode(StrEnum):
    EXPLORING = "exploring"
    CONCRETE_ROLE = "concrete_role"
    DIRECTIONAL = "directional"
    OUTCOME_DRIVEN = "outcome_driven"
    SUSTAIN_AND_DEEPEN = "sustain_and_deepen"


class Proficiency(StrEnum):
    BEGINNER = "Beginner"
    INTERMEDIATE = "Intermediate"
    ADVANCED = "Advanced"
    EXPERT = "Expert"


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class SkillClaim(_Model):
    """A skill one bullet demonstrates. `skill` may be an alias ("Vert.x"): the loader resolves it."""

    skill: Name
    proficiency: Proficiency | None = None
    years_applied: Annotated[float, Field(ge=0, le=60)] | None = None


class Bullet(_Model):
    id: Id
    text: Annotated[str, StringConstraints(strip_whitespace=True, min_length=12, max_length=2000)]
    skills: list[SkillClaim] = Field(default_factory=list)


class Experience(_Model):
    id: Id
    company: Name
    role: Name
    start_date: date | None = None
    end_date: date | None = None  # None with a start_date = current job
    tenure_months: Annotated[int, Field(ge=0, le=720)] | None = None
    bullets: list[Bullet] = Field(min_length=1)

    @model_validator(mode="after")
    def _dates(self) -> Self:
        if self.start_date and self.end_date and self.end_date < self.start_date:
            raise ValueError(f"experience {self.id}: end_date is before start_date")
        return self


class Credential(_Model):
    """A certification the candidate holds. Must name a `:Certification` in the seed taxonomy."""

    name: Name
    issued_date: date | None = None


class Exclusion(_Model):
    """A hard boundary: never claim, match or transfer into this skill for this candidate."""

    skill: Name
    reason: Annotated[str, StringConstraints(strip_whitespace=True, min_length=3, max_length=500)]
    verified_date: date


class DriverPreference(_Model):
    driver: Name  # a seed `:CareerDriver` name
    priority: Annotated[int, Field(ge=1, le=20)]


class ArchetypeMapping(_Model):
    archetype_id: Id  # a seed `:RoleArchetype` id
    confidence: Weight
    fit_reason: Annotated[str, StringConstraints(strip_whitespace=True, min_length=3, max_length=500)]


class CareerGoal(_Model):
    id: Id
    goal_mode: GoalMode = GoalMode.EXPLORING
    raw_intent: Annotated[str, StringConstraints(strip_whitespace=True, max_length=2000)] | None = None
    target_title: Name | None = None
    horizon: Annotated[str, StringConstraints(strip_whitespace=True, max_length=40)] | None = None
    weight_compensation: Weight = 0.5
    weight_stability_longevity: Weight = 0.5
    weight_leadership_scope: Weight = 0.5
    weight_work_life_balance: Weight = 0.5
    seeks_drivers: list[DriverPreference] = Field(default_factory=list)
    maps_to: list[ArchetypeMapping] = Field(default_factory=list)

    @model_validator(mode="after")
    def _consistent(self) -> Self:
        if self.goal_mode is GoalMode.CONCRETE_ROLE and not self.target_title:
            raise ValueError("goal_mode 'concrete_role' needs a target_title")
        drivers = [d.driver.casefold() for d in self.seeks_drivers]
        if len(drivers) != len(set(drivers)):
            raise ValueError("a career driver is listed twice in seeks_drivers")
        priorities = [d.priority for d in self.seeks_drivers]
        if len(priorities) != len(set(priorities)):
            raise ValueError("seeks_drivers priorities must be unique")
        archetypes = [m.archetype_id for m in self.maps_to]
        if len(archetypes) != len(set(archetypes)):
            raise ValueError("an archetype is listed twice in maps_to")
        return self


class CandidateInfo(_Model):
    id: Id
    name: Name | None = None  # display label only; keep real names out of committed files


class ResumeVersionInfo(_Model):
    id: Id
    version_tag: Name | None = None
    created_at: str | None = None  # ISO-8601 timestamp


class CandidateProfile(_Model):
    candidate: CandidateInfo
    resume_version: ResumeVersionInfo
    experiences: list[Experience] = Field(min_length=1)
    credentials: list[Credential] = Field(default_factory=list)
    excludes: list[Exclusion] = Field(default_factory=list)
    goal: CareerGoal | None = None

    @model_validator(mode="before")
    @classmethod
    def _drop_comments(cls, data: object) -> object:
        # Top-level keys starting with "_" are notes for the person editing the file.
        if isinstance(data, dict):
            return {k: v for k, v in data.items() if not str(k).startswith("_")}
        return data

    @field_validator("credentials")
    @classmethod
    def _unique_credentials(cls, value: list[Credential]) -> list[Credential]:
        names = [c.name.casefold() for c in value]
        if len(names) != len(set(names)):
            raise ValueError("a credential is listed twice")
        return value

    @model_validator(mode="after")
    def _consistent(self) -> Self:
        exp_ids = [e.id for e in self.experiences]
        if len(exp_ids) != len(set(exp_ids)):
            raise ValueError("experience ids must be unique")
        bullet_ids = [b.id for e in self.experiences for b in e.bullets]
        if len(bullet_ids) != len(set(bullet_ids)):
            raise ValueError("bullet ids must be unique")
        excluded = {x.skill.casefold() for x in self.excludes}
        if len(excluded) != len(self.excludes):
            raise ValueError("a skill is excluded twice")
        claimed = {c.skill.casefold(): b.id for b in self.bullets for c in b.skills}
        clash = sorted(set(claimed) & excluded)
        if clash:
            raise ValueError(f"skills both demonstrated and excluded: {', '.join(clash)} "
                             f"(bullets {', '.join(claimed[s] for s in clash)})")
        return self

    @property
    def bullets(self) -> list[Bullet]:
        return [b for e in self.experiences for b in e.bullets]

    def skill_names(self) -> set[str]:
        """Every skill name the profile mentions (claims and exclusions), as written."""
        return {c.skill for b in self.bullets for c in b.skills} | {x.skill for x in self.excludes}

    @classmethod
    def from_file(cls, path: str | Path) -> CandidateProfile:
        return cls.model_validate(json.loads(Path(path).read_text(encoding="utf-8")))


def bullet_embedding_id(resume_version_id: str, bullet: Bullet) -> str:
    """The pgvector chunk id P1-5 gives this bullet (first chunk when a long bullet is split)."""
    from pipelines.vectors.chunking import ResumeBullet, chunk_resume_bullets

    chunks = chunk_resume_bullets(resume_version_id, [ResumeBullet(bullet_id=bullet.id, text=bullet.text)])
    return chunks[0].chunk_id
