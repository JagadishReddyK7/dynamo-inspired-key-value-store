"""Declared conflict-resolution policies.

The policy is a cluster-wide setting (config: "conflict_policy") applied by the
coordinator to the reconciled sibling set before answering a GET.

- "siblings": return all concurrent versions; the CLIENT must reconcile them
              and write back with the returned context. (Default.)
- "lww":      last-writer-wins - pick the version with the highest
              (timestamp_ms, coordinator, clock) key. Deterministic, but silently
              discards concurrent updates (the partition experiment shows this).
              The clock is the final tie-break: two concurrent writes through
              the same coordinator in the same millisecond would otherwise tie,
              and the winner would depend on the order the replicas replied in.
"""

from __future__ import annotations

from .storage import Version

POLICIES = ("siblings", "lww")


def lww_key(v: Version) -> tuple:
    """Total order used by LWW: identical on every node and for every reply order."""
    return (v.timestamp_ms, v.coordinator, sorted(v.clock.to_dict().items()))


def lww_winner(versions: list[Version]) -> Version:
    return max(versions, key=lww_key)


def resolve(versions: list[Version], policy: str) -> list[Version]:
    if policy not in POLICIES:
        raise ValueError(f"unknown conflict policy {policy!r}; expected one of {POLICIES}")
    if policy == "siblings" or len(versions) <= 1:
        return list(versions)
    return [lww_winner(versions)]
