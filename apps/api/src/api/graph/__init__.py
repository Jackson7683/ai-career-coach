"""Neo4j Skill-Graph access for the API.

* `schema` (P2-1) applies and checks `ontology/cypher/schema.cypher`: constraints and
  indexes for the three sub-graphs (Skill & Capability, Market & Career Path, User Identity).
* `seed` (P2-2) loads the shared taxonomy in `ontology/cypher/seed_transferability.cql`.
* `profile` / `candidate` (P2-3) validate a verified candidate profile file and write it
  into Graph 3; `excludes` enforces hard `EXCLUDES` boundaries at query time; `signals`
  keeps inferred preferences in a separate buffer until the candidate confirms them.
"""

from api.graph.candidate import (
    LoadReport,
    ProfileConflict,
    delete_candidate,
    load_candidate,
    resolve_skills,
)
from api.graph.excludes import (
    Coverage,
    Exclusion,
    ExclusionSet,
    SkillMatch,
    exclusion_set,
    find_excluded_mentions,
    skill_coverage,
    verified_skills,
)
from api.graph.profile import EXAMPLE_PROFILE_PATH, CandidateProfile, GoalMode
from api.graph.schema import (
    SCHEMA_PATH,
    SchemaObject,
    SchemaReport,
    apply_schema,
    driver_from_env,
    expected_objects,
    load_statements,
    split_statements,
    verify_schema,
)
from api.graph.seed import SEED_PATH, SeedCounts, apply_seed, seed_counts
from api.graph.signals import (
    InMemorySignalBuffer,
    RedisSignalBuffer,
    Signal,
    SignalBuffer,
    SignalKind,
    confirm_signal,
)

__all__ = [
    "EXAMPLE_PROFILE_PATH",
    "SCHEMA_PATH",
    "SEED_PATH",
    "CandidateProfile",
    "Coverage",
    "Exclusion",
    "ExclusionSet",
    "GoalMode",
    "InMemorySignalBuffer",
    "LoadReport",
    "ProfileConflict",
    "RedisSignalBuffer",
    "SchemaObject",
    "SchemaReport",
    "SeedCounts",
    "Signal",
    "SignalBuffer",
    "SignalKind",
    "SkillMatch",
    "apply_schema",
    "apply_seed",
    "confirm_signal",
    "delete_candidate",
    "driver_from_env",
    "exclusion_set",
    "expected_objects",
    "find_excluded_mentions",
    "load_candidate",
    "load_statements",
    "resolve_skills",
    "seed_counts",
    "skill_coverage",
    "split_statements",
    "verified_skills",
    "verify_schema",
]
