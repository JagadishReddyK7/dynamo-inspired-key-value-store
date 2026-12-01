# Dynamo-Inspired Key-Value Store with Configurable Consistency

A replicated key-value store with client-configurable read and write quorums (R, W), N = 3 replicas per key, vector clocks for detecting concurrent writes, and an explicit conflict-resolution policy. Experiments compare latency, availability, stale-read frequency and returned versions under concurrent updates and network partitions.

Features:

- strict quorums with R and W chosen per request, N = 3 replicas on a consistent-hash ring
- client-ID vector clocks, siblings returned for explicit reconciliation, or last-writer-wins
- deletes as tombstones (`DELETE /kv/{key}`, `KVClient.delete`)
- read repair on every GET plus background anti-entropy (digest exchange every second)
- optional durable storage: `python scripts/run_cluster.py --data-dir data` keeps an append-only log per node, so a killed node restarts with its data
- fault injection (delays, partitions) through a network shim controlled by `/admin` endpoints




## Setup (Windows, PowerShell)

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
pytest                         # unit tests
python scripts\run_cluster.py  # start 5 nodes on ports 8001-8005 (Ctrl+C to stop)
```

On macOS / Linux the same steps are:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
pytest
python scripts/run_cluster.py
```

Python 3.9 or newer is enough. In the commands below, use `/` instead of `\` on macOS / Linux.

## Layout and ownership

| Path | What it is | Owner | Status |
|---|---|---|---|
| `kvstore/vclock.py` | Vector clocks (compare, merge, increment) | A | ✅ done + tested |
| `kvstore/storage.py` | Per-node sibling store, tombstones, durable log, `reconcile`, `context_of` | A | ✅ done + tested |
| `kvstore/policies.py` | `siblings` / `lww` resolution | A | ✅ done + tested |
| `kvstore/ring.py` | Consistent hashing, preference lists | B | ✅ done + tested |
| `kvstore/config.py`, `config/cluster.json` | Static cluster config | B | ✅ done |
| `scripts/run_cluster.py` | Launches all nodes as processes | B | ✅ done |
| `kvstore/network_shim.py` | Partition and delay injection for all node-to-node traffic | B | ✅ done + tested |
| `kvstore/coordinator.py` | Quorum GET/PUT/DELETE, background replication, read repair, anti-entropy | B / A | ✅ done + tested |
| `kvstore/server.py` | aiohttp routes (client, internal, admin) | B | ✅ done + tested |
| `client/client.py` | Client library with R/W settings, context, reconcile | C | ✅ done + tested |
| `experiments/oplog.py` | Shared CSV op-log format | C | ✅ done |
| `experiments/common.py` | Start/stop a real cluster, admin helpers | C | ✅ done |
| `experiments/{latency,stale_reads,availability,concurrent_writes}.py` | Experiments | C | ✅ done |
| `experiments/partition_test.py` | Partition, update both sides, heal, verify the rule | A | ✅ done (PASS/FAIL) |
| `experiments/crash_recovery.py` | Kill a node, keep writing, restart it, check durability + anti-entropy | A / B | ✅ done (PASS/FAIL) |
| `experiments/plot.py` | Report figures | C | ✅ done |
| `tests/` | 62 pytest tests (unit + in-process 5-node clusters) | all | ✅ all pass |
| `report/report.tex`, `report/report.pdf` | Final report (two-column LaTeX) with figures in `report/figures/` | all | ✅ done |

## Running the experiments

Each script starts its own 5-node cluster (pass `--no-spawn` to use one already started with `scripts\run_cluster.py`) and writes CSVs to `results/`.

```powershell
python experiments\partition_test.py      # PASS/FAIL for both policies (siblings, lww) + partition_summary.csv
python experiments\crash_recovery.py      # PASS/FAIL: kill a node, keep writing, restart it, anti-entropy catches it up
python experiments\latency.py             # p50/p95/p99 per (R, W)
python experiments\stale_reads.py         # stale-read % per (R, W)
python experiments\stale_reads.py --partition  # same, while one replica is cut off
python experiments\availability.py        # success rate with 0/1/2 replicas unreachable, both sides of a partition
python experiments\concurrent_writes.py   # versions returned + lost updates, siblings vs lww
python experiments\plot.py                # results\fig1..fig6 *.png
```

Or run everything (about 15 minutes, logs to `results\log_*.txt`):

```powershell
python scripts\run_experiments.py         # --quick for a 1-minute smoke test
```

Each module's docstring describes its algorithm.

## Results (final run)

| | Result |
|---|---|
| Partition test | 20/20 checks pass for `siblings` and `lww` |
| Crash recovery | 4/4 checks pass: killed node restarts from its log, anti-entropy delivers 20/20 missed writes with no client reads |
| Stale reads, R + W > N | **0** in 13,555 checked reads (healthy, wide delay, and during a partition) |
| Stale reads, R = W = 1 | 11.0 % healthy, 12.4 % with 5–200 ms delay, 22.3 % during a partition |
| Latency (median) | ≈ 16 / 30 / 43 ms when waiting for 1 / 2 / 3 replies |
| Availability | all 56 measured cases match "succeeds iff reachable replicas ≥ R (or W)" |
| Concurrent writes | `siblings`: 0 of 300 updates lost; `lww`: 52–67 % lost |

The full write-up is in [report/report.pdf](report/report.pdf). To rebuild it after a new run, copy `results/fig*.png` to `report/figures/` and compile `report/report.tex` twice with `pdflatex` (or upload the `report/` folder to Overleaf).


