"""Apply ontology/cypher/schema.cypher to Neo4j and check the result (P2-1).

    npm run stack:up                                   # Neo4j on bolt://localhost:7687
    uv run python scripts/apply_neo4j_schema.py        # apply (idempotent), then verify
    uv run python scripts/apply_neo4j_schema.py --verify-only

Connection: NEO4J_URI / NEO4J_USER / NEO4J_PASSWORD from the shell, `.env` or
`.env.local` (defaults match `.env.example`). Exits 1 if any constraint or index
is missing, defined differently, or not online.
"""

from __future__ import annotations

import argparse
import sys

from neo4j.exceptions import ServiceUnavailable

from api.graph import apply_schema, driver_from_env, expected_objects, verify_schema


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--verify-only", action="store_true", help="only compare the database with schema.cypher")
    parser.add_argument("--database", default=None, help="Neo4j database (default: the server's default)")
    args = parser.parse_args()

    objects = expected_objects()
    n_constraints = sum(o.category == "constraint" for o in objects)
    with driver_from_env() as driver:
        try:
            driver.verify_connectivity()
        except ServiceUnavailable as exc:
            print(f"Neo4j not reachable ({exc}). Start it with `npm run stack:up`.", file=sys.stderr)
            return 2
        if not args.verify_only:
            apply_schema(driver, database=args.database)
            print(f"applied {len(objects)} statements ({n_constraints} constraints, "
                  f"{len(objects) - n_constraints} indexes)")
        report = verify_schema(driver, database=args.database)
    for problem in report.problems:
        print(problem, file=sys.stderr)
    if report.extra:
        print(f"not in schema.cypher (left alone): {', '.join(report.extra)}")
    print(f"{report.expected - len(set(report.missing + report.mismatched + report.not_online))}"
          f"/{report.expected} constraints and indexes match and are online")
    return 0 if report.ok else 1


if __name__ == "__main__":
    sys.exit(main())
