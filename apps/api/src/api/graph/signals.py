"""Behavioral signal inference buffer (P2-3, BLUEPRINT "Behavioral Signal Inference Buffer").

Inferred preferences (a candidate keeps skipping roles that need Solidity, saves roles
that offer IC Longevity) are hunches, not facts. They live here, outside Neo4j, so no
verified Graph 3 query can ever read them: Redis in the running app (keys expire),
in memory in tests. Only `confirm_signal`, called after the candidate taps a
confirmation card (LangGraph `interrupt()`), turns one into a verified edge:

    buffer.record(Signal.exclude_skill("cand_01", "Solidity", evidence="skipped jd_884"))
    pending = buffer.pending("cand_01")                    # shown as "[Confirm: Exclude Solidity]"
    confirm_signal(driver, buffer, pending[0].key, candidate_id="cand_01")

Confirmed edges carry `source: "confirmed_signal"`, so reloading the profile file keeps them.
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from enum import StrEnum
from typing import TYPE_CHECKING, Protocol

from api.graph.candidate import CONFIRMED_SIGNAL_SOURCE, ProfileConflict, resolve_skills

if TYPE_CHECKING:
    from neo4j import Driver

DEFAULT_TTL_SECONDS = 30 * 24 * 3600
MAX_EVIDENCE = 20


class SignalKind(StrEnum):
    EXCLUDE_SKILL = "exclude_skill"  # value: skill name -> (:Candidate)-[:EXCLUDES]->(:Skill)
    SEEK_DRIVER = "seek_driver"      # value: driver name -> (:CareerGoal)-[:SEEKS_DRIVER]->(:CareerDriver)


@dataclass(frozen=True)
class Signal:
    candidate_id: str
    kind: SignalKind
    value: str
    count: int = 1
    evidence: tuple[str, ...] = ()  # e.g. "SKIPPED jd_884", newest last, capped at MAX_EVIDENCE
    first_seen: float = field(default_factory=time.time)
    last_seen: float = field(default_factory=time.time)

    @property
    def key(self) -> str:
        return f"{self.kind.value}:{self.value.casefold()}"

    @classmethod
    def exclude_skill(cls, candidate_id: str, skill: str, *, evidence: str | None = None) -> Signal:
        return cls(candidate_id, SignalKind.EXCLUDE_SKILL, skill, evidence=(evidence,) if evidence else ())

    @classmethod
    def seek_driver(cls, candidate_id: str, driver: str, *, evidence: str | None = None) -> Signal:
        return cls(candidate_id, SignalKind.SEEK_DRIVER, driver, evidence=(evidence,) if evidence else ())

    def merged(self, newer: Signal) -> Signal:
        return replace(self, count=self.count + newer.count,
                       evidence=(self.evidence + newer.evidence)[-MAX_EVIDENCE:],
                       last_seen=max(self.last_seen, newer.last_seen))

    def to_json(self) -> str:
        return json.dumps({"candidate_id": self.candidate_id, "kind": self.kind.value, "value": self.value,
                           "count": self.count, "evidence": list(self.evidence),
                           "first_seen": self.first_seen, "last_seen": self.last_seen})

    @classmethod
    def from_json(cls, raw: str | bytes) -> Signal:
        d = json.loads(raw)
        return cls(d["candidate_id"], SignalKind(d["kind"]), d["value"], d["count"], tuple(d["evidence"]),
                   d["first_seen"], d["last_seen"])


class SignalBuffer(Protocol):
    def record(self, signal: Signal) -> Signal: ...
    def pending(self, candidate_id: str) -> list[Signal]: ...
    def get(self, candidate_id: str, key: str) -> Signal | None: ...
    def discard(self, candidate_id: str, key: str) -> bool: ...


def _ordered(signals: list[Signal]) -> list[Signal]:
    return sorted(signals, key=lambda s: (-s.count, -s.last_seen, s.key))


class InMemorySignalBuffer:
    """For tests and single-process runs. No expiry."""

    def __init__(self) -> None:
        self._data: dict[str, dict[str, Signal]] = {}

    def record(self, signal: Signal) -> Signal:
        bucket = self._data.setdefault(signal.candidate_id, {})
        current = bucket.get(signal.key)
        bucket[signal.key] = current.merged(signal) if current else signal
        return bucket[signal.key]

    def pending(self, candidate_id: str) -> list[Signal]:
        return _ordered(list(self._data.get(candidate_id, {}).values()))

    def get(self, candidate_id: str, key: str) -> Signal | None:
        return self._data.get(candidate_id, {}).get(key)

    def discard(self, candidate_id: str, key: str) -> bool:
        return self._data.get(candidate_id, {}).pop(key, None) is not None


class RedisSignalBuffer:
    """One Redis hash per candidate (`<prefix>:<candidate_id>`, field = signal key).

    The whole hash expires `ttl_seconds` after the latest signal, so stale hunches fade.
    """

    def __init__(self, client, *, prefix: str = "signals", ttl_seconds: int = DEFAULT_TTL_SECONDS) -> None:
        self._r = client
        self._prefix = prefix
        self._ttl = ttl_seconds

    @classmethod
    def from_env(cls, **kwargs) -> RedisSignalBuffer:
        import os

        import redis
        from pipelines.envfile import load_env_files

        load_env_files()
        return cls(redis.Redis.from_url(os.environ.get("REDIS_URL", "redis://localhost:6379/0")), **kwargs)

    def _hash(self, candidate_id: str) -> str:
        return f"{self._prefix}:{candidate_id}"

    def record(self, signal: Signal) -> Signal:
        name = self._hash(signal.candidate_id)
        # Optimistic transaction so concurrent records of the same signal both count.
        with self._r.pipeline() as pipe:
            while True:
                try:
                    pipe.watch(name)
                    raw = pipe.hget(name, signal.key)
                    merged = Signal.from_json(raw).merged(signal) if raw else signal
                    pipe.multi()
                    pipe.hset(name, signal.key, merged.to_json())
                    pipe.expire(name, self._ttl)
                    pipe.execute()
                    return merged
                except Exception as exc:  # redis.WatchError: someone else wrote first, retry
                    if type(exc).__name__ != "WatchError":
                        raise

    def pending(self, candidate_id: str) -> list[Signal]:
        return _ordered([Signal.from_json(v) for v in self._r.hgetall(self._hash(candidate_id)).values()])

    def get(self, candidate_id: str, key: str) -> Signal | None:
        raw = self._r.hget(self._hash(candidate_id), key)
        return Signal.from_json(raw) if raw else None

    def discard(self, candidate_id: str, key: str) -> bool:
        return bool(self._r.hdel(self._hash(candidate_id), key))


def confirm_signal(driver: Driver, buffer: SignalBuffer, key: str, *, candidate_id: str,
                   reason: str | None = None, goal_id: str | None = None,
                   database: str | None = None) -> Signal:
    """Commit one pending signal as a verified Graph 3 edge, then drop it from the buffer.

    Only call this on the candidate's explicit confirmation. Refuses to exclude a skill
    the candidate's verified bullets demonstrate (that contradiction needs a profile edit).
    """
    signal = buffer.get(candidate_id, key)
    if signal is None:
        raise LookupError(f"no pending signal {key!r} for {candidate_id!r}")
    with driver.session(database=database) as session:
        if signal.kind is SignalKind.EXCLUDE_SKILL:
            session.execute_write(_confirm_exclusion, signal, reason)
        else:
            session.execute_write(_confirm_driver, signal, goal_id)
    buffer.discard(candidate_id, key)
    return signal


def _confirm_exclusion(tx, signal: Signal, reason: str | None) -> None:
    canonical = resolve_skills(tx, [signal.value])[signal.value]
    if canonical is None:
        raise ProfileConflict(f"unknown skill {signal.value!r}; add it to the taxonomy or the profile first")
    row = tx.run(
        """
        MATCH (c:Candidate {id: $cid}), (s:Skill {name: $skill})
        OPTIONAL MATCH (b:ResumeBullet {candidate_id: $cid})-[:DEMONSTRATES]->(d:Skill)
        WHERE d = s OR (d)-[:ALIAS_OF]->(s)
        RETURN c IS NOT NULL AS found, collect(b.id) AS bullets
        """,
        cid=signal.candidate_id, skill=canonical,
    ).single()
    if row is None or not row["found"]:
        raise LookupError(f"no candidate {signal.candidate_id!r} in the graph")
    if row["bullets"]:
        raise ProfileConflict(f"{canonical} is demonstrated by verified bullets {', '.join(row['bullets'])}; "
                              "edit the profile instead of excluding it")
    tx.run(
        """
        MATCH (c:Candidate {id: $cid}), (s:Skill {name: $skill})
        MERGE (c)-[e:EXCLUDES]->(s)
        ON CREATE SET e.source = $source, e.reason = $reason, e.verified_date = $today
        """,
        cid=signal.candidate_id, skill=canonical, source=CONFIRMED_SIGNAL_SOURCE,
        reason=reason or f"Confirmed by candidate from {signal.count} job interaction(s)",
        today=datetime.now(UTC).date().isoformat(),
    ).consume()


def _confirm_driver(tx, signal: Signal, goal_id: str | None) -> None:
    rows = list(tx.run(
        """
        MATCH (:Candidate {id: $cid})-[:PURSUES]->(g:CareerGoal)
        WHERE $gid IS NULL OR g.id = $gid
        RETURN g.id AS id
        """,
        cid=signal.candidate_id, gid=goal_id,
    ))
    if len(rows) != 1:
        raise ProfileConflict(f"need exactly one career goal for {signal.candidate_id!r} (found {len(rows)}); "
                              "pass goal_id")
    result = tx.run(
        """
        MATCH (g:CareerGoal {id: $gid}), (d:CareerDriver) WHERE toLower(d.name) = toLower($driver)
        OPTIONAL MATCH (g)-[existing:SEEKS_DRIVER]->(:CareerDriver)
        WITH g, d, coalesce(max(existing.priority), 0) AS lowest
        MERGE (g)-[s:SEEKS_DRIVER]->(d)
        ON CREATE SET s.priority = lowest + 1, s.source = $source
        RETURN d.name AS name
        """,
        gid=rows[0]["id"], driver=signal.value, source=CONFIRMED_SIGNAL_SOURCE,
    ).single()
    if result is None:
        raise ProfileConflict(f"unknown career driver {signal.value!r}")
