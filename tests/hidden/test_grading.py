"""Held-out grading for consistent-hash hinted-handoff cluster."""

from __future__ import annotations

import os
import sys
import threading
import uuid

import pytest
from fastapi.testclient import TestClient

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)


@pytest.fixture()
def ctx(tmp_path):
    from app import create_app
    from app.scheduling.clock import FakeClock

    db = tmp_path / f"{uuid.uuid4().hex}.db"
    clock = FakeClock()
    app = create_app(db_path=str(db), clock=clock, rf=3, vnodes_per_node=8)
    return {"client": TestClient(app), "clock": clock, "db": str(db), "app": app}


def _join(c, *ids):
    for i in ids:
        r = c.post("/nodes", json={"node_id": i})
        assert r.status_code == 201


def test_h_rf_placement_deterministic(ctx):
    c = ctx["client"]
    _join(c, "n1", "n2", "n3")
    p1 = c.get("/kv/sku_99/placement").json()
    p2 = c.get("/kv/sku_99/placement").json()
    assert p1["token"] == p2["token"]
    assert p1["all_replicas"] == p2["all_replicas"]
    assert len(p1["all_replicas"]) == 3
    assert len(set(p1["all_replicas"])) == 3


def test_h_put_replicates_to_rf(ctx):
    c = ctx["client"]
    _join(c, "n1", "n2", "n3")
    body = c.put("/kv/alpha", json={"value": {"v": 7}}).json()
    assert body["version"] == 1
    assert len(body["written_to"]) == 3
    assert body["hinted_to"] == []
    assert c.get("/metrics").json()["replica_rows"] == 3
    assert c.get("/kv/alpha").json()["value"]["v"] == 7


def test_h_hinted_handoff_and_replay(ctx):
    c = ctx["client"]
    _join(c, "n1", "n2", "n3")
    place = c.get("/kv/beta/placement").json()["all_replicas"]
    down = place[-1]
    assert c.post(f"/nodes/{down}/down").status_code == 200
    put = c.put("/kv/beta", json={"value": {"v": 2}}).json()
    assert down in put["hinted_to"]
    assert down not in put["written_to"]
    assert c.get("/metrics").json()["hints_pending"] >= 1
    # GET still works from remaining UP replicas
    assert c.get("/kv/beta").json()["value"]["v"] == 2
    c.post(f"/nodes/{down}/up")
    # before replay, down node may lack the row — GET still from others
    rep = c.post(
        "/hints/replay",
        json={"worker_id": "w1", "target_node_id": down, "lease_seconds": 30, "limit": 50},
    )
    assert rep.status_code == 200
    assert rep.json()["applied"] >= 1
    # second replay idempotent
    rep2 = c.post(
        "/hints/replay",
        json={"worker_id": "w1", "target_node_id": down, "lease_seconds": 30},
    )
    assert rep2.json()["applied"] == 0
    assert c.get("/metrics").json()["hints_applied"] >= 1
    store = ctx["app"].state.store
    row = store.conn.execute(
        "SELECT version FROM replica_rows WHERE node_id=? AND key='beta'", (down,)
    ).fetchone()
    assert row is not None and int(row["version"]) == 1


def test_h_rebalance_after_join(ctx):
    c = ctx["client"]
    _join(c, "n1", "n2")
    c.put("/kv/gamma", json={"value": {"v": 3}})
    before = c.get("/metrics").json()["replica_rows"]
    _join(c, "n3")
    rb = c.post("/rebalance", json={"worker_id": "w", "lease_seconds": 30})
    assert rb.status_code == 200
    assert rb.json()["status"] == "SUCCEEDED"
    after = c.get("/metrics").json()["replica_rows"]
    assert after >= before
    assert c.get("/kv/gamma").json()["value"]["v"] == 3
    # n3 should own some replica of gamma if it is in new placement
    place = c.get("/kv/gamma/placement").json()["all_replicas"]
    store = ctx["app"].state.store
    for nid in place:
        if store.get_node(nid)["status"] == "UP":
            row = store.conn.execute(
                "SELECT 1 FROM replica_rows WHERE node_id=? AND key='gamma'", (nid,)
            ).fetchone()
            assert row is not None


def test_h_restart_same_db(ctx):
    from app import create_app
    from app.scheduling.clock import FakeClock

    c = ctx["client"]
    _join(c, "n1", "n2", "n3")
    c.put("/kv/persist", json={"value": {"v": 9}})
    app2 = create_app(db_path=ctx["db"], clock=FakeClock(1_700_000_050.0), rf=3)
    c2 = TestClient(app2)
    assert c2.get("/kv/persist").json()["value"]["v"] == 9
    assert c2.get("/metrics").json()["replica_rows"] >= 3
    app2.state.store.conn.close()


def test_h_concurrent_same_key_versions(ctx):
    from app.domain.service import ClusterService
    from app.persistence.db import connect
    from app.scheduling.clock import FakeClock

    c = ctx["client"]
    _join(c, "n1", "n2", "n3")
    db = ctx["db"]
    errors = []

    def worker(i):
        store = ClusterService(connect(db), clock=FakeClock(), rf=3)
        try:
            store.put("race", {"i": i})
        except Exception as exc:
            errors.append(str(exc))
        finally:
            store.conn.close()

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors
    store = ClusterService(connect(db), clock=FakeClock(), rf=3)
    got = store.get("race")
    assert got["version"] == 8
    store.conn.close()


def test_h_replay_interrupt_atomic(ctx):
    c = ctx["client"]
    _join(c, "n1", "n2", "n3")
    down = c.get("/kv/zzz/placement").json()["all_replicas"][-1]
    c.post(f"/nodes/{down}/down")
    c.put("/kv/zzz", json={"value": {"v": 1}})
    c.post(f"/nodes/{down}/up")
    c.post("/_test/failures/arm", json={"process_interrupt": True})
    bad = c.post(
        "/hints/replay",
        json={"worker_id": "w", "target_node_id": down, "lease_seconds": 30},
    )
    assert bad.status_code in (400, 503)
    assert c.get("/metrics").json()["hints_applied"] == 0
    ok = c.post(
        "/hints/replay",
        json={"worker_id": "w", "target_node_id": down, "lease_seconds": 30},
    )
    assert ok.status_code == 200
    assert ok.json()["applied"] >= 1


def test_h_optimistic_put(ctx):
    c = ctx["client"]
    _join(c, "n1", "n2", "n3")
    c.put("/kv/opt", json={"value": {"v": 1}})
    stale = c.put("/kv/opt", json={"value": {"v": 2}, "expected_version": 0})
    assert stale.status_code == 409
    ok = c.put("/kv/opt", json={"value": {"v": 2}, "expected_version": 1})
    assert ok.status_code == 200
    assert ok.json()["version"] == 2


def test_h_metrics_and_audit(ctx):
    c = ctx["client"]
    _join(c, "n1", "n2", "n3")
    c.put("/kv/m", json={"value": {"v": 1}})
    m = c.get("/metrics").json()
    assert m["nodes_up"] == 3
    assert m["vnodes"] == 24
    assert m["replica_rows"] == 3
    assert m["audit_events"] >= 1
    actions = {a["action"] for a in c.get("/audit").json()}
    assert "NODE_JOINED" in actions
    assert "KV_PUT" in actions
