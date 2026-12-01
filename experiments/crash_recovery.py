"""Crash a node, keep writing, restart it, and check durability + anti-entropy.
Automated PASS/FAIL check (exit code 1 if any check fails).

Steps (5 real node processes, durable storage in a temporary directory):
  1. write K keys with W=3, so every replica (including victim node V) has them
  2. kill V with SIGKILL (no clean shutdown)
  3. while V is down: writes with W=2 still succeed (V's keys have 2 live replicas);
     write a second value to every key
  4. restart V from its log
  5. check: V still holds the step-1 versions it had before the crash (durability)
  6. without any client GET, wait for anti-entropy: V must receive the step-3
     writes it missed, so all replicas converge

Usage:  python experiments/crash_recovery.py [--keys 20]
Output: results/crash_recovery.csv (one row per check)
"""

from __future__ import annotations

import asyncio
import csv
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import aiohttp  # noqa: E402

from client.client import KVClient, make_client_id  # noqa: E402
from experiments.common import ROOT, Cluster, base_parser, config_variant  # noqa: E402
from kvstore.config import load_config  # noqa: E402


def start_node(cfg_path: Path, node_id: str, data_dir: Path) -> subprocess.Popen:
    return subprocess.Popen([sys.executable, "-m", "kvstore.server", "--node-id", node_id,
                             "--config", str(cfg_path), "--data-dir", str(data_dir)], cwd=ROOT)


def stored_values(state: dict, key: str) -> list:
    return sorted(str(v["value"]) for v in state["store"].get(key, []) if not v["deleted"])


async def run(args) -> list[dict]:
    cfg_path = config_variant(args.config, delay=(5, 50))
    cfg = load_config(cfg_path)
    data_dir = Path(tempfile.mkdtemp(prefix="kv-data-"))
    procs = {n.id: start_node(cfg_path, n.id, data_dir) for n in cfg.nodes}
    rows: list[dict] = []

    def check(ok: bool, what: str, detail: str = "") -> None:
        print(f"  [{'PASS' if ok else 'FAIL'}] {what}" + (f"  ({detail})" if detail else ""))
        rows.append({"check": what, "ok": int(ok), "detail": detail})

    try:
        async with aiohttp.ClientSession() as session:
            c = Cluster(cfg, session)
            await c.wait_healthy()
            victim = "n3"
            keys = [k for k in (f"crash-{i}" for i in range(400))
                    if victim in c.replicas(k)][:args.keys]
            other = next(n for n in c.urls if n != victim)
            print(f"  victim {victim}; {len(keys)} keys replicated on it")

            # 1. everybody has v1
            async with KVClient(c.urls[other], make_client_id("w1"), w=3) as kv:
                for k in keys:
                    await kv.put(k, "v1")
            before = await c.state(victim)
            check(all(stored_values(before, k) == ["v1"] for k in keys),
                  "victim holds v1 for every key before the crash")

            # 2. crash
            procs[victim].kill()
            procs[victim].wait()
            print(f"  killed {victim} (SIGKILL)")

            # 3. writes continue with W=2
            ok_writes = 0
            async with KVClient(c.urls[other], make_client_id("w2"), w=2) as kv:
                for k in keys:
                    res = await kv.get(k, r=2)
                    await kv.put(k, "v2", context=res.context)
                    ok_writes += 1
            check(ok_writes == len(keys), "W=2 writes succeed while the victim is down",
                  f"{ok_writes}/{len(keys)}")

            # 4. restart from the log
            procs[victim] = start_node(cfg_path, victim, data_dir)
            await c.wait_healthy()
            after = await c.state(victim)
            check(all(stored_values(after, k) in (["v1"], ["v2"]) for k in keys)
                  and after["durable"],
                  "restarted victim recovered its data from the log")

            # 5. anti-entropy (no client reads) brings the missed writes
            loop = asyncio.get_running_loop()
            end = loop.time() + args.wait
            while loop.time() < end:
                state = await c.state(victim)
                if all(stored_values(state, k) == ["v2"] for k in keys):
                    break
                await asyncio.sleep(0.25)
            state = await c.state(victim)
            caught_up = sum(stored_values(state, k) == ["v2"] for k in keys)
            check(caught_up == len(keys),
                  "anti-entropy delivered every missed write without any read",
                  f"{caught_up}/{len(keys)} keys after {args.wait:.0f}s max")
    finally:
        for p in procs.values():
            if p.poll() is None:
                p.terminate()
        for p in procs.values():
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()
        shutil.rmtree(data_dir, ignore_errors=True)
    return rows


def main() -> None:
    p = base_parser(__doc__.splitlines()[0])
    p.add_argument("--keys", type=int, default=20)
    p.add_argument("--wait", type=float, default=10.0, help="max seconds for anti-entropy")
    args = p.parse_args()
    rows = asyncio.run(run(args))
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    with (out / "crash_recovery.csv").open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=["check", "ok", "detail"])
        w.writeheader()
        w.writerows(rows)
    failed = sum(1 for r in rows if not r["ok"])
    print("\nOVERALL:", "PASS" if failed == 0 else f"FAIL ({failed} failed checks)")
    raise SystemExit(1 if failed else 0)


if __name__ == "__main__":
    main()
