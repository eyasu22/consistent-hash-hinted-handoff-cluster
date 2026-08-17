# Consistent-Hash Hinted-Handoff Cluster

## Business scenario

You are building a **local simulation of a multi-node key-value cluster** (think a tiny Dynamo-style ring).

Physical nodes join and leave. Keys are placed with **consistent hashing** onto virtual nodes, then copied to **N replicas** walking clockwise on the ring. If a replica is **DOWN**, the write must still succeed by storing a **hint** on a live coordinator. When that node comes back **UP**, a worker **replays hints** in order so the replica catches up **without duplicating** versions.

A membership change must **rebalance** keys onto the new replica set under a durable worker lease. Two workers must not double-apply the same hint.

This is not CRUD. The hard part is **ring placement + replica writes + hinted handoff + ordered replay + rebalance + concurrency**.

## Goals

Implement FastAPI + SQLite supporting:

- node join / down / up
- virtual-node consistent hash ring
- PUT/GET with replica factor `RF` (default 3, or `min(3, n_up)` )
- hinted handoff for DOWN replicas
- lease-based hint replay
- lease-based rebalance after membership change
- optimistic `version` on stored values (per node replica row)
- restart recovery from the same SQLite file
- metrics + append-only audit
- FakeClock and failure injection (no long sleeps)

## Domain model

### Node

- `node_id` (unique)
- `status`: `UP` | `DOWN`
- `generation` (increments on each UP after DOWN — fencing)
- `created_at` / `updated_at`

### Virtual node

- `vnode_id`
- `node_id`
- `token` (unsigned 64-bit int, unique on the ring)

Each physical node owns a fixed set of vnodes (default **8**), created at join. Tokens are stable for the node’s lifetime.

### Replica record

- `node_id`
- `key`
- `value` JSON
- `version`
- `updated_at`
- unique `(node_id, key)`

### Hint

- `hint_id`
- `target_node_id` (the DOWN replica)
- `key`
- `op`: `PUT`
- `value` JSON
- `version`
- `created_at`
- `applied` (0/1)
- unique `(target_node_id, key, version)` so replay is idempotent

### Rebalance job

- `job_id`
- `status`: `PENDING` | `RUNNING` | `SUCCEEDED` | `FAILED`
- `lease_owner` / `lease_expires_at`

## Required API

- `POST /nodes` → 201
- `GET /nodes`
- `POST /nodes/{node_id}/down`
- `POST /nodes/{node_id}/up`
- `GET /ring`
- `PUT /kv/{key}`
- `GET /kv/{key}`
- `GET /kv/{key}/placement`
- `POST /hints/replay`
- `POST /rebalance`
- `GET /metrics`
- `GET /audit`
- `GET /health`
- `POST /_test/clock/advance`
- `POST /_test/failures/arm`

Factory:

```python
from app import create_app
app = create_app(db_path="cluster.db", clock=FakeClock(...), rf=3, vnodes_per_node=8)
```

### Join node

```json
{ "node_id": "n1" }
```

Creates the node `UP` and 8 vnodes with distinct tokens. Duplicate `node_id` → 409.

### Down / up

`POST /nodes/{id}/down` marks DOWN. Further replica writes for that node become **hints**.

`POST /nodes/{id}/up` marks UP, increments `generation`, and does **not** by itself copy data — callers must `POST /hints/replay`.

### Placement

Hash `key` with SHA-256, take the first 8 bytes as a uint64 token. Walk the ring clockwise from that token and collect **distinct physical nodes** until `RF` (or all UP nodes if fewer). That ordered list is the replica set.

`GET /kv/{key}/placement` returns `{ "token", "replicas": ["n1", "n2", ...] }` using **current UP nodes only** for live reads, plus `all_replicas` including DOWN members of the intended RF walk over the full ring (UP+DOWN still hashed).

Intended replica set for writes uses the ring of **all known nodes** (UP and DOWN) so a DOWN node still “owns” its slot and receives a hint.

### PUT

```json
{ "value": {"item": 1}, "expected_version": null }
```

- Compute intended replica set (RF distinct nodes on the full ring).
- For each **UP** replica: upsert replica row. First insert version=1; later PUTs increment version. If `expected_version` is set, **every UP replica that already has the key** must match or the PUT returns 409 and no replica/hint is committed.
- For each **DOWN** replica: insert a hint with the **new** version that would have been written (max existing version for that key across replicas + 1, or 1).
- If no UP replica exists, still persist hints for DOWN replicas if any nodes exist; if zero nodes, 400.
- Same transaction as WAL-style: all replica writes + hints + audit commit together.
- Return `{ "key", "version", "written_to": [...], "hinted_to": [...] }` with 201 on first global version 1 else 200.

### GET

Read from UP replicas in placement order. Return the value with the **highest version** among UP replicas that store the key. If none, 404.

### Hint replay

```json
{ "worker_id": "w1", "target_node_id": "n2", "lease_seconds": 30, "limit": 100 }
```

Claims a durable lease for `(hints, target_node_id)` (store lease on a `hint_leases` row). Applies unapplied hints for that node in `(created_at, hint_id)` order onto that node’s replica table. Skip if `applied=1`. After apply, mark applied.

If target is still DOWN → 409.

Idempotent: replaying twice does not bump version twice.

### Rebalance

```json
{ "worker_id": "w1", "lease_seconds": 30 }
```

Creates or claims a single PENDING/RUNNING rebalance job (one active job). For every live key (union of keys on UP replicas), compute the **new** intended replica set. Copy the highest-version value onto missing UP replicas. Do not delete extra copies in this task (leave stale replicas; GET still uses max version on UP intended? **GET uses UP replicas that currently store the key, max version** — tests will GET after rebalance from new owners).

Interrupt during replay/rebalance rolls back the transaction.

## Concurrency

Concurrent PUTs of **different keys** may proceed. Concurrent PUTs of the **same key** serialize via `BEGIN IMMEDIATE` so versions stay monotonic with no duplicate `(node_id, key, version)` chaos.

Two replay workers for the same target: only one holds the lease.

## Checksums / integrity

Not required beyond transactional SQLite. Versions must be monotonic per `(node_id, key)`.

## Metrics (live)

- `nodes_up`
- `nodes_down`
- `vnodes`
- `replica_rows`
- `hints_pending`
- `hints_applied`
- `rebalances_succeeded`
- `audit_events`

## Definition of done

1. Ring placement is deterministic and RF-correct.
2. PUT writes UP replicas and hints DOWN ones.
3. Replay after UP restores hinted keys exactly once.
4. Rebalance copies keys onto new owners after join.
5. Concurrent same-key PUTs never fork versions incorrectly.
6. Interrupt leaves no partial hint apply.
7. Restart reopens the same SQLite file.
8. `tests/test.sh` writes `/logs/verifier/reward.txt`; reference reaches full reward.

## Constraints

- Offline only — nodes are rows, not real network servers
- No Redis/Cassandra/external brokers
- No long sleeps — FakeClock
- Do not weaken verifier files
