"""Visible tests for Consistent-Hash Hinted-Handoff Cluster."""

from __future__ import annotations

import os
import sys

import pytest
from fastapi.testclient import TestClient

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)


@pytest.fixture()
def client(tmp_path):
    from app import create_app
    from app.scheduling.clock import FakeClock

    try:
        app = create_app(db_path=str(tmp_path / "c.db"), clock=FakeClock(), rf=3, vnodes_per_node=8)
    except TypeError:
        app = create_app()
    return TestClient(app)


def test_health(client):
    r = client.get("/health")
    assert r.status_code == 200
    assert r.json().get("status") == "ok"


def test_join_and_put_get(client):
    n = client.post("/nodes", json={"node_id": "n1"})
    if n.status_code == 404:
        pytest.skip("nodes API not implemented")
    assert n.status_code == 201
    client.post("/nodes", json={"node_id": "n2"})
    p = client.put("/kv/item_a", json={"value": {"q": 1}})
    assert p.status_code in (200, 201)
    g = client.get("/kv/item_a")
    assert g.status_code == 200
    assert g.json()["value"]["q"] == 1


def test_ring_and_placement(client):
    a = client.post("/nodes", json={"node_id": "a"})
    if a.status_code != 201:
        pytest.skip("not implemented")
    client.post("/nodes", json={"node_id": "b"})
    ring = client.get("/ring")
    if ring.status_code == 404:
        pytest.skip("ring not implemented")
    assert len(ring.json()["vnodes"]) == 16
    place = client.get("/kv/hello/placement")
    assert place.status_code == 200
    assert 1 <= len(place.json()["replicas"]) <= 3


def test_basic_down_hint_metric(client):
    if client.post("/nodes", json={"node_id": "n1"}).status_code != 201:
        pytest.skip("not implemented")
    client.post("/nodes", json={"node_id": "n2"})
    client.post("/nodes", json={"node_id": "n3"})
    client.post("/nodes/n3/down")
    client.put("/kv/k1", json={"value": {"x": 1}})
    m = client.get("/metrics").json()
    assert m["nodes_down"] >= 1
