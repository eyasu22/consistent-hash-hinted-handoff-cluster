from __future__ import annotations

from pathlib import Path
from typing import Any

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from app.domain.models import DomainError
from app.domain.service import ClusterService
from app.persistence.db import connect
from app.scheduling.clock import Clock, FakeClock, SystemClock
from app.scheduling.failures import FailureInjector


class NodeCreate(BaseModel):
    node_id: str


class PutBody(BaseModel):
    value: Any
    expected_version: int | None = None


class ReplayBody(BaseModel):
    worker_id: str
    target_node_id: str
    lease_seconds: float = 30.0
    limit: int = 100


class RebalanceBody(BaseModel):
    worker_id: str
    lease_seconds: float = 30.0


class ClockAdvance(BaseModel):
    seconds: float


class FailuresArm(BaseModel):
    transient_db_failures: int | None = None
    process_interrupt: bool | None = None


def create_app(
    db_path: str | Path | None = None,
    clock: Clock | None = None,
    injector: FailureInjector | None = None,
    rf: int = 3,
    vnodes_per_node: int = 8,
) -> FastAPI:
    clock = clock or SystemClock()
    injector = injector or FailureInjector()
    store = ClusterService(
        connect(db_path), clock=clock, injector=injector, rf=rf, vnodes_per_node=vnodes_per_node
    )
    app = FastAPI(title="Consistent-Hash Hinted-Handoff Cluster", version="1.0.0")
    app.state.store = store
    app.state.clock = clock
    app.state.injector = injector

    @app.exception_handler(DomainError)
    async def _err(_req: Request, exc: DomainError) -> JSONResponse:
        return JSONResponse(status_code=exc.status_code, content=exc.to_dict())

    @app.get("/health")
    def health() -> dict[str, Any]:
        return store.health()

    @app.get("/metrics")
    def metrics() -> dict[str, Any]:
        return store.metrics()

    @app.post("/nodes", status_code=201)
    def join(body: NodeCreate) -> dict[str, Any]:
        return store.join_node(body.node_id)

    @app.get("/nodes")
    def nodes() -> list[dict[str, Any]]:
        return store.list_nodes()

    @app.post("/nodes/{node_id}/down")
    def down(node_id: str) -> dict[str, Any]:
        return store.mark_down(node_id)

    @app.post("/nodes/{node_id}/up")
    def up(node_id: str) -> dict[str, Any]:
        return store.mark_up(node_id)

    @app.get("/ring")
    def ring() -> dict[str, Any]:
        return store.get_ring()

    @app.put("/kv/{key}")
    def put(key: str, body: PutBody) -> JSONResponse:
        rec, code = store.put(key, body.value, body.expected_version)
        return JSONResponse(status_code=code, content=rec)

    @app.get("/kv/{key}")
    def get(key: str) -> dict[str, Any]:
        return store.get(key)

    @app.get("/kv/{key}/placement")
    def place(key: str) -> dict[str, Any]:
        return store.placement(key)

    @app.post("/hints/replay")
    def replay(body: ReplayBody) -> dict[str, Any]:
        return store.replay_hints(
            worker_id=body.worker_id,
            target_node_id=body.target_node_id,
            lease_seconds=body.lease_seconds,
            limit=body.limit,
        )

    @app.post("/rebalance")
    def rebalance(body: RebalanceBody) -> dict[str, Any]:
        return store.rebalance(body.worker_id, body.lease_seconds)

    @app.get("/audit")
    def audit(limit: int = 100) -> list[dict[str, Any]]:
        return store.list_audit(limit)

    @app.post("/_test/clock/advance")
    def advance(body: ClockAdvance) -> dict[str, Any]:
        if not isinstance(clock, FakeClock):
            raise DomainError("clock_not_fake", "fake clock required")
        return {"now": clock.advance(body.seconds)}

    @app.post("/_test/failures/arm")
    def arm(body: FailuresArm) -> dict[str, str]:
        if body.transient_db_failures is not None:
            injector.arm_transient_db_failures(body.transient_db_failures)
        if body.process_interrupt:
            injector.arm_process_interrupt()
        return {"status": "armed"}

    return app
