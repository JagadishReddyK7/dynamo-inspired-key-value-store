"""Per-node local storage holding the set of concurrent versions (siblings) per key.

Invariant: for every key, the stored versions are pairwise CONCURRENT - no
stored version descends from another.

Deletes are versions too (tombstones, `deleted=True`): a delete must win over
the versions it has seen and lose to / stay concurrent with the ones it has not,
exactly like a write. Tombstones are hidden from clients by the coordinator.

Durability (optional): when `path` is given, every change is appended to a
JSON-lines log before put() returns. On start-up the log is replayed and then
compacted (rewritten with only the current versions), so a restarted node comes
back with the data it had.
"""

from __future__ import annotations

import hashlib
import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable

from .vclock import VectorClock, merge_all


@dataclass(frozen=True)
class Version:
    value: Any
    clock: VectorClock
    timestamp_ms: int = 0          # wall-clock time set by coordinator (used by LWW)
    coordinator: str = ""          # node id that coordinated the write (LWW tiebreak)
    deleted: bool = False          # tombstone written by a DELETE

    def to_dict(self) -> dict:
        return {
            "value": self.value,
            "clock": self.clock.to_dict(),
            "timestamp_ms": self.timestamp_ms,
            "coordinator": self.coordinator,
            "deleted": self.deleted,
        }

    @classmethod
    def from_dict(cls, data: dict) -> "Version":
        return cls(
            value=data["value"],
            clock=VectorClock.from_dict(data.get("clock")),
            timestamp_ms=int(data.get("timestamp_ms", 0)),
            coordinator=str(data.get("coordinator", "")),
            deleted=bool(data.get("deleted", False)),
        )


def apply_version(existing: list[Version], incoming: Version) -> tuple[list[Version], bool]:
    """Merge one incoming version into a sibling set.

    Returns (new_sibling_list, changed).
    - If some stored version already descends (>=) the incoming one, it is obsolete: ignore.
    - Otherwise drop every stored version the incoming one descends, and add it.
    """
    for v in existing:
        if v.clock.descends(incoming.clock):
            return existing, False
    kept = [v for v in existing if not incoming.clock.descends(v.clock)]
    kept.append(incoming)
    return kept, True


def reconcile(versions: Iterable[Version]) -> list[Version]:
    """Reduce any collection of versions (e.g. replies from R replicas) to the
    set of maximal, pairwise-concurrent versions. Duplicates are removed."""
    result: list[Version] = []
    for v in versions:
        result, _ = apply_version(result, v)
    return result


def context_of(versions: Iterable[Version]) -> VectorClock:
    """The causal context returned to clients on GET = merge of all sibling clocks."""
    return merge_all(v.clock for v in versions)


def live(versions: Iterable[Version]) -> list[Version]:
    """The versions a client should see: tombstones removed."""
    return [v for v in versions if not v.deleted]


def digest(versions: Iterable[Version]) -> str:
    """Order-independent fingerprint of a sibling set (used by anti-entropy)."""
    parts = sorted(json.dumps(v.to_dict(), sort_keys=True) for v in versions)
    return hashlib.sha1("\n".join(parts).encode("utf-8")).hexdigest()[:20]


class LocalStore:
    def __init__(self, path: str | Path | None = None, fsync: bool = False):
        self._data: dict[str, list[Version]] = {}
        self._path = Path(path) if path else None
        self._fsync = fsync
        self._log = None
        if self._path is not None:
            self._recover()

    # ---- durability -----------------------------------------------------------
    def _recover(self) -> None:
        """Replay the log (ignoring a torn last line), then compact it."""
        self._path.parent.mkdir(parents=True, exist_ok=True)
        if self._path.exists():
            with self._path.open(encoding="utf-8") as fh:
                for line in fh:
                    try:
                        rec = json.loads(line)
                        version = Version.from_dict(rec["v"])
                    except (ValueError, KeyError, TypeError):
                        continue          # partial write from a crash: skip it
                    self._data[rec["k"]], _ = apply_version(self._data.get(rec["k"], []),
                                                            version)
        tmp = self._path.with_suffix(self._path.suffix + ".tmp")
        with tmp.open("w", encoding="utf-8") as fh:
            for key, versions in self._data.items():
                for v in versions:
                    fh.write(json.dumps({"k": key, "v": v.to_dict()}) + "\n")
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, self._path)
        self._log = self._path.open("a", encoding="utf-8")

    def _append(self, key: str, version: Version) -> None:
        if self._log is None:
            return
        self._log.write(json.dumps({"k": key, "v": version.to_dict()}) + "\n")
        self._log.flush()
        if self._fsync:
            os.fsync(self._log.fileno())

    def close(self) -> None:
        if self._log is not None:
            self._log.close()
            self._log = None

    # ---- operations -----------------------------------------------------------
    def get(self, key: str) -> list[Version]:
        return list(self._data.get(key, []))

    def put(self, key: str, version: Version) -> bool:
        """Apply a version; returns True if the stored state changed."""
        updated, changed = apply_version(self._data.get(key, []), version)
        if changed:
            self._append(key, version)
            self._data[key] = updated
        return changed

    def put_many(self, key: str, versions: Iterable[Version]) -> bool:
        """Apply several versions (used by replication, read repair, anti-entropy)."""
        changed = False
        for v in versions:
            changed |= self.put(key, v)
        return changed

    def keys(self) -> list[str]:
        return list(self._data.keys())

    def digest(self, key: str) -> str:
        return digest(self._data.get(key, []))

    def dump(self) -> dict[str, list[dict]]:
        return {k: [v.to_dict() for v in vs] for k, vs in self._data.items()}
