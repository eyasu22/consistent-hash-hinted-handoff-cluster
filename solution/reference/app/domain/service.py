from __future__ import annotations

import json
import sqlite3
import uuid
from typing import Any

from app.cluster.ring import key_token, vnode_token, walk_replicas
from app.domain.models import ConflictError, DomainError, NodeStatus, NotFoundError
from app.persistence.db import init_db
from app.scheduling.clock import Clock, SystemClock
from app.scheduling.failures import FailureInjector


def _id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex}"


class ClusterService:
    def __init__(
        self,
        conn: sqlite3.Connection,
        clock: Clock | None = None,
        injector: FailureInjector | None = None,
        rf: int = 3,
        vnodes_per_node: int = 8,
    ):
        self.conn = conn
        self.clock = clock or SystemClock()
        self.injector = injector or FailureInjector()
        self.rf = max(1, int(rf))
        self.vnodes_per_node = max(1, int(vnodes_per_node))
        init_db(self.conn)

    def health(self) -> dict[str, Any]:
        self.conn.execute("SELECT 1")
        return {"status": "ok", "clock_now": self.clock.now()}

    def _ring(self, *, up_only: bool = False) -> list[tuple[int, str]]:
        if up_only:
            rows = self.conn.execute(
                """
                SELECT v.token, v.node_id FROM vnodes v
                JOIN nodes n ON n.node_id = v.node_id
                WHERE n.status='UP'
                ORDER BY v.token, v.node_id
                """
            ).fetchall()
        else:
            rows = self.conn.execute(
                "SELECT token, node_id FROM vnodes ORDER BY token, node_id"
            ).fetchall()
        return [(int(r["token"]), r["node_id"]) for r in rows]

    def _rf(self, n_nodes: int) -> int:
        return max(1, min(self.rf, n_nodes)) if n_nodes else 0

    # ── nodes ────────────────────────────────────────────────────
    def join_node(self, node_id: str) -> dict[str, Any]:
        if not node_id:
            raise DomainError("invalid_node", "node_id required")
        now = self.clock.now()
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            existing = self.conn.execute(
                "SELECT * FROM nodes WHERE node_id=?", (node_id,)
            ).fetchone()
            if existing:
                raise ConflictError("duplicate_node", f"node exists: {node_id}")
            self.conn.execute(
                "INSERT INTO nodes(node_id, status, generation, created_at, updated_at) VALUES (?, 'UP', 1, ?, ?)",
                (node_id, now, now),
            )
            for i in range(self.vnodes_per_node):
                self.conn.execute(
                    "INSERT INTO vnodes(vnode_id, node_id, token) VALUES (?, ?, ?)",
                    (_id("vn"), node_id, vnode_token(node_id, i)),
                )
            self._audit("NODE_JOINED", entity_id=node_id, detail={}, now=now)
            self.conn.commit()
        except DomainError:
            self.conn.rollback()
            raise
        except sqlite3.IntegrityError as exc:
            self.conn.rollback()
            raise ConflictError("duplicate_node", f"node exists: {node_id}") from exc
        except Exception:
            self.conn.rollback()
            raise
        return self.get_node(node_id)

    def get_node(self, node_id: str) -> dict[str, Any]:
        row = self.conn.execute("SELECT * FROM nodes WHERE node_id=?", (node_id,)).fetchone()
        if not row:
            raise NotFoundError("node_not_found", f"unknown node: {node_id}")
        return dict(row)

    def list_nodes(self) -> list[dict[str, Any]]:
        return [dict(r) for r in self.conn.execute("SELECT * FROM nodes ORDER BY node_id").fetchall()]

    def mark_down(self, node_id: str) -> dict[str, Any]:
        now = self.clock.now()
        self.get_node(node_id)
        self.conn.execute(
            "UPDATE nodes SET status='DOWN', updated_at=? WHERE node_id=?", (now, node_id)
        )
        self._audit("NODE_DOWN", entity_id=node_id, detail={}, now=now)
        self.conn.commit()
        return self.get_node(node_id)

    def mark_up(self, node_id: str) -> dict[str, Any]:
        now = self.clock.now()
        row = self.get_node(node_id)
        self.conn.execute(
            "UPDATE nodes SET status='UP', generation=generation+1, updated_at=? WHERE node_id=?",
            (now, node_id),
        )
        self._audit(
            "NODE_UP",
            entity_id=node_id,
            detail={"generation": int(row["generation"]) + 1},
            now=now,
        )
        self.conn.commit()
        return self.get_node(node_id)

    def get_ring(self) -> dict[str, Any]:
        ring = self._ring(up_only=False)
        return {
            "vnodes": [{"token": t, "node_id": n} for t, n in ring],
            "nodes": self.list_nodes(),
        }

    def placement(self, key: str) -> dict[str, Any]:
        token = key_token(key)
        full = self._ring(up_only=False)
        up = self._ring(up_only=True)
        n_all = len({n for _, n in full})
        n_up = len({n for _, n in up})
        all_replicas = walk_replicas(token, full, self._rf(n_all))
        live = walk_replicas(token, up, self._rf(n_up))
        return {
            "key": key,
            "token": token,
            "replicas": live,
            "all_replicas": all_replicas,
        }

    # ── kv ───────────────────────────────────────────────────────
    def put(self, key: str, value: Any, expected_version: int | None = None) -> tuple[dict[str, Any], int]:
        if not key:
            raise DomainError("invalid_key", "key required")
        now = self.clock.now()
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            self.injector.maybe_fail_db("put")
            full = self._ring(up_only=False)
            nodes = list({n for _, n in full})
            if not nodes:
                raise DomainError("no_nodes", "join at least one node")
            intended = walk_replicas(key_token(key), full, self._rf(len(nodes)))
            statuses = {
                r["node_id"]: r["status"]
                for r in self.conn.execute("SELECT node_id, status FROM nodes").fetchall()
            }
            existing = self.conn.execute(
                "SELECT node_id, version FROM replica_rows WHERE key=?", (key,)
            ).fetchall()
            by_node = {r["node_id"]: int(r["version"]) for r in existing}
            if expected_version is not None:
                for nid in intended:
                    if statuses.get(nid) == NodeStatus.UP.value and nid in by_node:
                        if by_node[nid] != int(expected_version):
                            raise ConflictError("stale_version", "replica version conflict")
            new_version = (max(by_node.values()) + 1) if by_node else 1
            written: list[str] = []
            hinted: list[str] = []
            payload = json.dumps(value, sort_keys=True)
            for nid in intended:
                if statuses.get(nid) == NodeStatus.UP.value:
                    self.conn.execute(
                        """
                        INSERT INTO replica_rows(node_id, key, value_json, version, updated_at)
                        VALUES (?, ?, ?, ?, ?)
                        ON CONFLICT(node_id, key) DO UPDATE SET
                          value_json=excluded.value_json,
                          version=excluded.version,
                          updated_at=excluded.updated_at
                        """,
                        (nid, key, payload, new_version, now),
                    )
                    written.append(nid)
                else:
                    self.conn.execute(
                        """
                        INSERT OR IGNORE INTO hints(
                          hint_id, target_node_id, key, value_json, version, created_at, applied
                        ) VALUES (?, ?, ?, ?, ?, ?, 0)
                        """,
                        (_id("hnt"), nid, key, payload, new_version, now),
                    )
                    hinted.append(nid)
            self._audit(
                "KV_PUT",
                entity_id=key,
                detail={"version": new_version, "written_to": written, "hinted_to": hinted},
                now=now,
            )
            if self.injector.consume_process_interrupt():
                raise DomainError("process_interrupted", "injected interrupt", status_code=503)
            self.conn.commit()
        except DomainError:
            self.conn.rollback()
            raise
        except Exception:
            self.conn.rollback()
            raise
        code = 201 if new_version == 1 else 200
        return {
            "key": key,
            "value": value,
            "version": new_version,
            "written_to": written,
            "hinted_to": hinted,
        }, code

    def get(self, key: str) -> dict[str, Any]:
        rows = self.conn.execute(
            """
            SELECT r.* FROM replica_rows r
            JOIN nodes n ON n.node_id = r.node_id
            WHERE r.key=? AND n.status='UP'
            ORDER BY r.version DESC, r.node_id
            """,
            (key,),
        ).fetchall()
        if not rows:
            raise NotFoundError("key_not_found", f"unknown key: {key}")
        best = rows[0]
        return {
            "key": key,
            "value": json.loads(best["value_json"]),
            "version": best["version"],
            "node_id": best["node_id"],
        }

    # ── hints ────────────────────────────────────────────────────
    def replay_hints(
        self,
        *,
        worker_id: str,
        target_node_id: str,
        lease_seconds: float = 30.0,
        limit: int = 100,
    ) -> dict[str, Any]:
        if not worker_id:
            raise DomainError("invalid_worker", "worker_id required")
        now = self.clock.now()
        limit = max(1, min(int(limit), 1000))
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            node = self.conn.execute(
                "SELECT * FROM nodes WHERE node_id=?", (target_node_id,)
            ).fetchone()
            if not node:
                raise NotFoundError("node_not_found", f"unknown node: {target_node_id}")
            if node["status"] != NodeStatus.UP.value:
                raise ConflictError("node_down", "target node is DOWN")
            lease = self.conn.execute(
                "SELECT * FROM hint_leases WHERE target_node_id=?", (target_node_id,)
            ).fetchone()
            if (
                lease
                and float(lease["expires_at"]) > now
                and lease["worker_id"] != worker_id
            ):
                raise ConflictError("lease_held", f"hints held by {lease['worker_id']}")
            self.conn.execute(
                """
                INSERT INTO hint_leases(target_node_id, worker_id, expires_at)
                VALUES (?, ?, ?)
                ON CONFLICT(target_node_id) DO UPDATE SET
                  worker_id=excluded.worker_id,
                  expires_at=excluded.expires_at
                """,
                (target_node_id, worker_id, now + float(lease_seconds)),
            )
            hints = self.conn.execute(
                """
                SELECT * FROM hints
                WHERE target_node_id=? AND applied=0
                ORDER BY created_at, hint_id
                LIMIT ?
                """,
                (target_node_id, limit),
            ).fetchall()
            applied = 0
            for h in hints:
                self.conn.execute(
                    """
                    INSERT INTO replica_rows(node_id, key, value_json, version, updated_at)
                    VALUES (?, ?, ?, ?, ?)
                    ON CONFLICT(node_id, key) DO UPDATE SET
                      value_json=CASE WHEN excluded.version >= replica_rows.version THEN excluded.value_json ELSE replica_rows.value_json END,
                      version=MAX(replica_rows.version, excluded.version),
                      updated_at=CASE WHEN excluded.version >= replica_rows.version THEN excluded.updated_at ELSE replica_rows.updated_at END
                    """,
                    (target_node_id, h["key"], h["value_json"], h["version"], now),
                )
                self.conn.execute(
                    "UPDATE hints SET applied=1 WHERE hint_id=?", (h["hint_id"],)
                )
                applied += 1
            if self.injector.consume_process_interrupt():
                raise DomainError("process_interrupted", "injected interrupt", status_code=503)
            self.conn.execute("DELETE FROM hint_leases WHERE target_node_id=?", (target_node_id,))
            self._audit(
                "HINTS_REPLAYED",
                entity_id=target_node_id,
                detail={"applied": applied, "worker_id": worker_id},
                now=now,
            )
            self.conn.commit()
        except DomainError:
            self.conn.rollback()
            raise
        except Exception:
            self.conn.rollback()
            raise
        return {"target_node_id": target_node_id, "applied": applied}

    def rebalance(self, worker_id: str, lease_seconds: float = 30.0) -> dict[str, Any]:
        if not worker_id:
            raise DomainError("invalid_worker", "worker_id required")
        now = self.clock.now()
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            job = self.conn.execute(
                "SELECT * FROM rebalance_jobs WHERE status IN ('PENDING','RUNNING') ORDER BY created_at LIMIT 1"
            ).fetchone()
            if job is None:
                jid = _id("reb")
                self.conn.execute(
                    """
                    INSERT INTO rebalance_jobs(job_id, status, lease_owner, lease_expires_at, created_at, updated_at)
                    VALUES (?, 'RUNNING', ?, ?, ?, ?)
                    """,
                    (jid, worker_id, now + float(lease_seconds), now, now),
                )
            else:
                if (
                    job["lease_owner"]
                    and job["lease_expires_at"]
                    and float(job["lease_expires_at"]) > now
                    and job["lease_owner"] != worker_id
                ):
                    raise ConflictError("lease_held", f"rebalance held by {job['lease_owner']}")
                jid = job["job_id"]
                self.conn.execute(
                    """
                    UPDATE rebalance_jobs
                    SET status='RUNNING', lease_owner=?, lease_expires_at=?, updated_at=?
                    WHERE job_id=?
                    """,
                    (worker_id, now + float(lease_seconds), now, jid),
                )
            full = self._ring(up_only=False)
            nodes = list({n for _, n in full})
            keys = [
                r["key"]
                for r in self.conn.execute("SELECT DISTINCT key FROM replica_rows").fetchall()
            ]
            copied = 0
            for key in keys:
                intended = walk_replicas(key_token(key), full, self._rf(len(nodes)))
                best = self.conn.execute(
                    """
                    SELECT r.* FROM replica_rows r
                    JOIN nodes n ON n.node_id=r.node_id
                    WHERE r.key=? AND n.status='UP'
                    ORDER BY r.version DESC
                    LIMIT 1
                    """,
                    (key,),
                ).fetchone()
                if not best:
                    continue
                statuses = {
                    r["node_id"]: r["status"]
                    for r in self.conn.execute("SELECT node_id, status FROM nodes").fetchall()
                }
                for nid in intended:
                    if statuses.get(nid) != NodeStatus.UP.value:
                        continue
                    exists = self.conn.execute(
                        "SELECT 1 FROM replica_rows WHERE node_id=? AND key=?", (nid, key)
                    ).fetchone()
                    if exists:
                        continue
                    self.conn.execute(
                        """
                        INSERT INTO replica_rows(node_id, key, value_json, version, updated_at)
                        VALUES (?, ?, ?, ?, ?)
                        """,
                        (nid, key, best["value_json"], best["version"], now),
                    )
                    copied += 1
            if self.injector.consume_process_interrupt():
                raise DomainError("process_interrupted", "injected interrupt", status_code=503)
            self.conn.execute(
                """
                UPDATE rebalance_jobs
                SET status='SUCCEEDED', lease_owner=NULL, lease_expires_at=NULL, updated_at=?
                WHERE job_id=?
                """,
                (now, jid),
            )
            self._audit("REBALANCE_SUCCEEDED", entity_id=jid, detail={"copied": copied}, now=now)
            self.conn.commit()
        except DomainError:
            self.conn.rollback()
            raise
        except Exception:
            self.conn.rollback()
            raise
        return {"job_id": jid, "copied": copied, "status": "SUCCEEDED"}

    def metrics(self) -> dict[str, Any]:
        up = self.conn.execute("SELECT COUNT(*) AS c FROM nodes WHERE status='UP'").fetchone()["c"]
        down = self.conn.execute("SELECT COUNT(*) AS c FROM nodes WHERE status='DOWN'").fetchone()["c"]
        vnodes = self.conn.execute("SELECT COUNT(*) AS c FROM vnodes").fetchone()["c"]
        rows = self.conn.execute("SELECT COUNT(*) AS c FROM replica_rows").fetchone()["c"]
        pending = self.conn.execute("SELECT COUNT(*) AS c FROM hints WHERE applied=0").fetchone()["c"]
        applied = self.conn.execute("SELECT COUNT(*) AS c FROM hints WHERE applied=1").fetchone()["c"]
        reb = self.conn.execute(
            "SELECT COUNT(*) AS c FROM rebalance_jobs WHERE status='SUCCEEDED'"
        ).fetchone()["c"]
        audit = self.conn.execute("SELECT COUNT(*) AS c FROM audit_events").fetchone()["c"]
        return {
            "nodes_up": up,
            "nodes_down": down,
            "vnodes": vnodes,
            "replica_rows": rows,
            "hints_pending": pending,
            "hints_applied": applied,
            "rebalances_succeeded": reb,
            "audit_events": audit,
            "clock_now": self.clock.now(),
        }

    def list_audit(self, limit: int = 100) -> list[dict[str, Any]]:
        limit = max(1, min(int(limit), 1000))
        rows = self.conn.execute(
            "SELECT * FROM audit_events ORDER BY created_at, event_id LIMIT ?", (limit,)
        ).fetchall()
        out = []
        for r in rows:
            d = dict(r)
            d["detail"] = json.loads(d["detail"])
            out.append(d)
        return out

    def _audit(self, action: str, *, entity_id: str | None, detail: dict[str, Any], now: float | None = None) -> None:
        ts = self.clock.now() if now is None else now
        self.conn.execute(
            """
            INSERT INTO audit_events(event_id, action, entity_id, detail, created_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (_id("aud"), action, entity_id, json.dumps(detail or {}, sort_keys=True), ts),
        )
