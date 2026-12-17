"""Validate a verified candidate profile and load it into Neo4j Graph 3 (P2-3).

    cp ontology/candidates/example_candidate.json ontology/candidates/private/me.json   # then edit it
    uv run python scripts/load_candidate.py ontology/candidates/private/me.json --check   # offline validation
    uv run python scripts/load_candidate.py ontology/candidates/private/me.json           # or: npm run graph:candidate -- <file>
    uv run python scripts/load_candidate.py <file> --require "Postgres,Kafka,AWS Kinesis"  # coverage check

Needs the schema and seed taxonomy first (`npm run graph:schema && npm run graph:seed`).
`ontology/candidates/private/` is git-ignored: real profiles stay on this machine.
Reloading is idempotent; the file replaces what it held before (see `api.graph.candidate`).
"""

from __future__ import annotations

import argparse
import sys

from api.graph import (
    CandidateProfile,
    ProfileConflict,
    driver_from_env,
    exclusion_set,
    load_candidate,
    skill_coverage,
    verified_skills,
)
from neo4j.exceptions import ServiceUnavailable
from pydantic import ValidationError


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("profile", help="profile JSON file")
    parser.add_argument("--check", action="store_true", help="validate the file only; no database")
    parser.add_argument("--require", default="", help="comma-separated skills to score against the loaded graph")
    parser.add_argument("--database", default=None)
    args = parser.parse_args()

    try:
        profile = CandidateProfile.from_file(args.profile)
    except (ValidationError, ValueError) as exc:
        print(f"invalid profile: {exc}", file=sys.stderr)
        return 1
    print(f"{args.profile}: {len(profile.experiences)} experiences, {len(profile.bullets)} bullets, "
          f"{len(profile.excludes)} exclusions, goal: {profile.goal.goal_mode if profile.goal else 'none'}")
    if args.check:
        return 0

    cid = profile.candidate.id
    with driver_from_env() as driver:
        try:
            driver.verify_connectivity()
        except ServiceUnavailable as exc:
            print(f"Neo4j not reachable ({exc}). Start it with `npm run stack:up`.", file=sys.stderr)
            return 2
        try:
            report = load_candidate(driver, profile, database=args.database)
        except ProfileConflict as exc:
            print(f"not loaded: {exc}", file=sys.stderr)
            return 1
        print(f"loaded {cid}: {report.experiences} experiences, {report.bullets} bullets, "
              f"{report.demonstrates} skill claims, {report.credentials} credentials, {report.excludes} exclusions, "
              f"{report.seeks_drivers} drivers, {report.maps_to} archetype mappings")
        for written, canonical in sorted(report.resolved.items()):
            print(f"  resolved {written!r} -> {canonical!r}")
        if report.provisional_skills:
            print(f"  not in the taxonomy, created as provisional: {', '.join(report.provisional_skills)}")
        print(f"verified skills: {', '.join(verified_skills(driver, cid, database=args.database))}")
        excl = exclusion_set(driver, cid, database=args.database)
        for x in excl.exclusions:
            print(f"  EXCLUDES {x.skill} ({', '.join(x.aliases) or 'no aliases'}): {x.reason}")
        required = [s.strip() for s in args.require.split(",") if s.strip()]
        for m in skill_coverage(driver, cid, required, database=args.database):
            via = f" via {' -> '.join(m.path)}" if m.path else ""
            print(f"  {m.requirement:<24} {m.status.value:<9} {m.score:.2f}{via}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
