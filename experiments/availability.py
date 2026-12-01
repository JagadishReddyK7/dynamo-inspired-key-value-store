"""Availability vs (R, W) under unreachable replicas.

Scenarios: 0, 1, 2 replicas of the key unreachable. The k replicas are cut off
with a symmetric /admin/partition.
  side "majority": the client talks to a coordinator that is NOT a replica of
                   the key and sits on the majority side (it reaches N - k replicas).
  side "minority": (k = 1 only) the client talks to the cut-off replica itself,
                   i.e. the side of a 1|2 replica split that holds ONE replica.
                   Together with "majority", k = 1 this measures both sides of
                   the same partition.
For each (side, k, R, W): success rate of gets and puts, and their latency (the
latency of operations while a partition is in place).

Expected (strict quorum, N=3): an operation needing q acks succeeds only if the
coordinator still reaches >= q replicas: N - k on the majority side, k on the
minority side. E.g. W=3 fails with a single replica down; on the minority side
only R=1 / W=1 work; R=3 / W=3 fail on both sides.

Usage:  python experiments/availability.py [--ops 20] [--delay 5 50]
Output: results/availability.csv (op log), results/availability_summary.csv
"""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import pandas as pd  # noqa: E402

from client.client import KVClient, KVError, make_client_id  # noqa: E402
from experiments.common import base_parser, cluster, config_variant  # noqa: E402
from experiments.oplog import OpLog  # noqa: E402

SETTINGS = [(1, 1), (1, 2), (2, 1), (2, 2), (1, 3), (3, 1), (3, 3)]
# (side, replicas unreachable)
SCENARIOS = [("majority", 0), ("majority", 1), ("majority", 2), ("minority", 1)]
N = 3
TAG_RE = r"avail_(?:(majority|minority)_)?down(\d)_r(\d)w(\d)"


def tag(side: str, down: int, r: int, w: int) -> str:
    return f"avail_{side}_down{down}_r{r}w{w}"


async def worker(url, key, r, w, ops, log, exp):
    async with KVClient(url, make_client_id("avail"), r=r, w=w,
                        oplog=log, experiment=exp) as kv:
        for i in range(ops):
            for op in (kv.get(key), kv.put(key, i)):
                try:
                    await op
                except KVError:
                    pass


async def run(args) -> Path:
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    csv_path = out / "availability.csv"
    cfg_path = config_variant(args.config, delay=tuple(args.delay))
    async with cluster(cfg_path, spawn=not args.no_spawn) as c:
        await c.set_delay(*args.delay)
        with OpLog(csv_path) as log:
            for side, down in SCENARIOS:
                for r, w in SETTINGS:
                    key = f"avail-{side}-d{down}-r{r}w{w}"
                    replicas = c.replicas(key)
                    outsider = next(n for n in c.urls if n not in replicas)
                    async with KVClient(c.urls[outsider], w=3) as seed:
                        await seed.put(key, -1)                  # all 3 replicas start equal
                    unreachable = replicas[:down]
                    coord = unreachable[0] if side == "minority" else outsider
                    if unreachable:
                        await c.partition(set(c.urls) - set(unreachable), unreachable)
                    await asyncio.gather(*(worker(c.urls[coord], key, r, w, args.ops // args.workers,
                                                  log, tag(side, down, r, w))
                                           for _ in range(args.workers)))
                    await c.heal()
                print(f"  done: {side} side, {down} replica(s) unreachable", flush=True)
    return csv_path


def summarise(csv_path: Path) -> pd.DataFrame:
    """Success rate per (side, down, r, w, op), plus latency of the successful
    operations (p50/p95) and of the failed ones (p50: how fast a client
    learns that the quorum cannot be met)."""
    df = pd.read_csv(csv_path, keep_default_na=False)
    parts = df["experiment"].str.extract(TAG_RE)
    df["side"] = parts[0].fillna("majority")      # older logs have no side
    df[["down", "r", "w"]] = parts[[1, 2, 3]].astype(int)
    df["latency_ms"] = df["end_ms"].astype(float) - df["start_ms"].astype(float)
    keys = ["side", "down", "r", "w", "op"]
    table = (df.groupby(keys)["ok"].agg(["mean", "size"])
             .rename(columns={"mean": "success_rate", "size": "ops"}))
    ok = df[df["ok"] == 1].groupby(keys)["latency_ms"]
    table["ok_p50_ms"] = ok.median()
    table["ok_p95_ms"] = ok.quantile(0.95)
    table["fail_p50_ms"] = df[df["ok"] == 0].groupby(keys)["latency_ms"].median()
    table = table.reset_index()
    need = table["r"].where(table["op"] == "get", table["w"])
    reachable = (N - table["down"]).where(table["side"] == "majority", table["down"])
    table["expected_ok"] = reachable >= need
    return table.sort_values(["side", "op", "down", "r", "w"]).round(2)


def main() -> None:
    p = base_parser(__doc__.splitlines()[0])
    p.add_argument("--ops", type=int, default=60, help="gets and puts per (setting, scenario)")
    p.add_argument("--workers", type=int, default=4)
    p.add_argument("--delay", type=int, nargs=2, default=[5, 50], metavar=("MIN", "MAX"))
    args = p.parse_args()
    csv_path = asyncio.run(run(args))
    summary = summarise(csv_path)
    summary.to_csv(Path(args.out) / "availability_summary.csv", index=False)
    print(summary.to_string(index=False))
    mismatch = summary[(summary["success_rate"] > 0.5) != summary["expected_ok"]]
    if len(mismatch):
        print("\nWARNING: unexpected availability for:\n" + mismatch.to_string(index=False))


if __name__ == "__main__":
    main()
