"""Neo4j Skill-Graph access for the API (P2-1).

`schema` applies and checks `ontology/cypher/schema.cypher`: the constraints and
indexes for the three sub-graphs (Skill & Capability, Market & Career Path, User
Identity). Seed data (P2-2) and candidate loaders (P2-3) build on it.
"""

from api.graph.schema import (
    SCHEMA_PATH, SchemaObject, SchemaReport, apply_schema, driver_from_env, expected_objects, load_statements,
    split_statements, verify_schema,
)

__all__ = [
    "SCHEMA_PATH",
    "SchemaObject",
    "SchemaReport",
    "apply_schema",
    "driver_from_env",
    "expected_objects",
    "load_statements",
    "split_statements",
    "verify_schema",
]
