"""Load ontology/cypher/seed_transferability.cql into Neo4j (P2-2).

    npm run stack:up && npm run graph:schema    # Neo4j up, constraints in place
    uv run python scripts/seed_neo4j_taxonomy.py         # or: npm run graph:seed
    uv run python scripts/seed_neo4j_taxonomy.py --counts-only

Idempotent (MERGE on the P2-1 unique keys); runs in one transaction. Connection:
NEO4J_URI / NEO4J_USER / NEO4J_PASSWORD from the shell, `.env` or `.env.local`.
"""

from __future__ import annotations

import argparse
import sys

from api.graph import apply_seed, driver_from_env, seed_counts
from neo4j.exceptions import ServiceUnavailable


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--counts-only", action="store_true", help="only print what the taxonomy holds")
    parser.add_argument("--database", default=None)
    args = parser.parse_args()
    with driver_from_env() as driver:
        try:
            driver.verify_connectivity()
        except ServiceUnavailable as exc:
            print(f"Neo4j not reachable ({exc}). Start it with `npm run stack:up`.", file=sys.stderr)
            return 2
        if not args.counts_only:
            print(f"applied {apply_seed(driver, database=args.database)} seed statements")
        counts = seed_counts(driver, database=args.database)
    for name, value in counts.as_dict().items():
        print(f"{name:>18}: {value}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
