"""Durable storage, deletes (tombstones) and anti-entropy."""

from __future__ import annotations

import json

from client.client import KVClient
from conftest import run_cluster
from kvstore.storage import LocalStore, Version, digest
from kvstore.vclock import VectorClock
from test_cluster import eventually, get, put


def ver(value, deleted=False, **clock):
    return Version(value, VectorClock(clock), deleted=deleted)


# ---- durable storage -------------------------------------------------------------
def test_log_is_replayed_after_restart(tmp_path):
    path = tmp_path / "n1.log"
    s = LocalStore(path)
    s.put("k", ver("a", c1=1))
    s.put("k", ver("b", c1=2))          # supersedes "a"
    s.put("x", ver("y", c2=1))
    s.close()
    s2 = LocalStore(path)
    assert [v.value for v in s2.get("k")] == ["b"]
    assert [v.value for v in s2.get("x")] == ["y"]
    # recovery compacts the log: only current versions are kept
    assert len(path.read_text().splitlines()) == 2
    s2.close()


def test_torn_last_line_is_ignored(tmp_path):
    path = tmp_path / "n1.log"
    s = LocalStore(path)
    s.put("k", ver("a", c1=1))
    s.close()
    with path.open("a") as fh:
        fh.write('{"k": "k", "v": {"value": "half')      # crash mid-write
    s2 = LocalStore(path)
    assert [v.value for v in s2.get("k")] == ["a"]
    s2.close()


async def test_node_restart_keeps_data(tmp_path):
    data = tmp_path / "data"
    async with run_cluster(tmp_path, data_dir=data) as c:
        assert (await put(c, "n1", "k", "persisted", w=3))[0] == 200
    # every node process is gone; start a new cluster on the same data directory
    async with run_cluster(tmp_path, data_dir=data) as c:
        status, body = await get(c, "n2", "k", r=3)
        assert status == 200 and [v["value"] for v in body["versions"]] == ["persisted"]


# ---- deletes -------------------------------------------------------------------------
def test_digest_ignores_sibling_order():
    a, b = ver("a", c1=1), ver("b", c2=1)
    assert digest([a, b]) == digest([b, a]) != digest([a])


async def delete(c, node, key, context, w=2, client_id="t1"):
    async with c.session.delete(f"{c.urls[node]}/kv/{key}", params={"w": w},
                                json={"context": context, "client_id": client_id}) as resp:
        return resp.status, await resp.json()


async def test_delete_hides_key_but_keeps_context(cluster):
    _, w1 = await put(cluster, "n1", "k", "v", w=3)
    status, d = await delete(cluster, "n2", "k", w1["version"]["clock"], w=3)
    assert status == 200 and d["version"]["deleted"] is True
    status, body = await get(cluster, "n3", "k", r=3)
    assert body["versions"] == []
    assert body["context"] == d["version"]["clock"]     # a later write supersedes it
    _, w2 = await put(cluster, "n1", "k", "again", w=3, context=body["context"])
    _, body = await get(cluster, "n4", "k", r=3)
    assert [v["value"] for v in body["versions"]] == ["again"]


async def test_concurrent_write_survives_a_delete(cluster):
    _, base = await put(cluster, "n1", "k", "v0", w=3, client_id="c0")
    ctx = base["version"]["clock"]
    await delete(cluster, "n1", "k", ctx, w=3, client_id="c1")      # saw v0
    await put(cluster, "n2", "k", "v1", w=3, context=ctx, client_id="c2")  # concurrent
    _, body = await get(cluster, "n3", "k", r=3)
    assert [v["value"] for v in body["versions"]] == ["v1"]
    assert set(body["context"]) == {"c0", "c1", "c2"}


async def test_lww_delete_wins_when_newer(lww_cluster):
    c = lww_cluster
    _, w1 = await put(c, "n1", "k", "v", w=3)
    await delete(c, "n1", "k", w1["version"]["clock"], w=3)
    _, body = await get(c, "n2", "k", r=3)
    assert body["versions"] == []


async def test_client_delete(cluster):
    async with KVClient(cluster.urls["n1"], r=3, w=3) as kv:
        await kv.put("cart", ["milk"])
        res = await kv.get("cart")
        await kv.delete("cart", context=res.context)
        assert (await kv.get("cart")).versions == []
        await kv.put("cart", ["eggs"])
        assert (await kv.get("cart")).values == [["eggs"]]


# ---- anti-entropy ------------------------------------------------------------------
async def test_anti_entropy_repairs_without_any_read(cluster):
    key = "k"
    a, b, cc = cluster.replicas(key)
    _, base = await put(cluster, a, key, "v0", w=3, client_id="c0")
    ctx = base["version"]["clock"]
    cluster.partition([n for n in cluster.urls if n != cc], [cc])
    await put(cluster, a, key, "v1", w=2, context=ctx, client_id="c1")
    await put(cluster, cc, key, "v2", w=1, context=ctx, client_id="c2")
    cluster.heal()
    assert cluster.values_at(cc, key) != cluster.values_at(a, key)
    # one round on `a` pulls v2 from c and pushes v1 to c - no client read needed
    changed = await cluster.coordinator(a).anti_entropy_round()
    assert changed >= 2
    expected = [json.dumps("v1"), json.dumps("v2")]
    assert cluster.values_at(a, key) == cluster.values_at(cc, key) == expected
    await cluster.coordinator(b).anti_entropy_round()
    assert cluster.values_at(b, key) == expected


async def test_anti_entropy_skips_partitioned_peers(cluster):
    key = "k"
    a, _, cc = cluster.replicas(key)
    cluster.partition([n for n in cluster.urls if n != cc], [cc])
    await put(cluster, a, key, "v", w=2)
    await cluster.coordinator(a).anti_entropy_round()      # must not raise
    assert cluster.store(cc).get(key) == []


async def test_background_anti_entropy_loop(tmp_path):
    async with run_cluster(tmp_path, anti_entropy_ms=50) as c:
        key = "k"
        a, b, cc = c.replicas(key)
        c.partition([n for n in c.urls if n != cc], [cc])
        await put(c, a, key, "v", w=2)
        c.heal()
        # nobody reads the key, yet the background loop brings c up to date
        assert await eventually(lambda: c.values_at(cc, key) == [json.dumps("v")],
                                timeout=3.0)
