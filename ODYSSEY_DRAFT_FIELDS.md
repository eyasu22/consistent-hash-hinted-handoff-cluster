# Consistent-Hash Hinted-Handoff Cluster — Odyssey draft paste fields

## Title
Consistent-Hash Hinted-Handoff Cluster

## Working slug
consistent-hash-hinted-handoff-cluster

## Collection family
Product clone

## Task family
systems_integration

## Verifier family
programmatic

## Objective
Build a local multi-node key-value cluster on FastAPI + SQLite using consistent hashing and virtual nodes. PUT must write an RF replica set, store hinted handoff records for DOWN nodes, replay hints exactly once after a node returns UP under a durable worker lease, rebalance keys after membership changes, keep per-key versions monotonic under concurrent writers, and roll back partial replay on injected interrupts. Restart must reopen the same SQLite file. Done means tests/test.sh writes Harbor reward 1.0 to /logs/verifier/reward.txt for the reference solution.

## Motivation
Datastores that skip hinted handoff drop writes while a replica is down; naive rebalance double-applies copies. This task grades ring placement, replica writes, ordered hint replay, and lease-safe catch-up offline without real network nodes.

## Environment summary
Python 3.12 slim image with FastAPI, Uvicorn, Pydantic, HTTPX, and Pytest installed at image-build time. The image bakes only the incomplete starter under /app/app; tests/ and solution/ are not present in the agent image. Runtime is fully offline (network_mode = none). Nodes are durable rows in local SQLite with FakeClock and failure injection. No Redis, Cassandra, or cloud SDKs.

## Difficulty explanation
Difficulty is composing deterministic consistent-hash placement, RF replica writes mixed with hints for DOWN owners, idempotent ordered hint replay under leases, rebalance copies onto new owners after join, BEGIN IMMEDIATE version monotonicity for concurrent same-key PUTs, and transactional rollback on interrupt. A single-table KV will pass some visible checks and fail held-out handoff/rebalance/concurrency channels.

## Expert time estimate (hours)
11

## Oracle strategy
solution/solve.sh installs solution/reference/app into /app/app (Harbor) or ./app (local). The reference uses SHA-256 ring tokens, clockwise distinct-node RF walks, SQLite BEGIN IMMEDIATE PUTs, hint rows for DOWN replicas, lease-claimed replay, rebalance copies, FakeClock, and failure injection. After install, tests/test.sh yields reward 1.0.

## Verification strategy
Canonical entrypoint: tests/test.sh.

Visible split (tests/visible/): health, join+put/get, ring/placement, down+metrics.

Hidden/decisive split (tests/hidden/): deterministic RF placement, live RF replication, hinted handoff + idempotent replay, rebalance after join, restart same SQLite file, concurrent same-key versions, replay interrupt atomicity, optimistic expected_version, metrics/audit consistency.

Writes /logs/verifier/reward.txt (float [0,1]), reward.json, and a weighted channel report.

## Binary success condition
/logs/verifier/reward.txt contains 1 (or 1.0) after tests/test.sh, meaning every weighted channel passed—including hinted handoff replay and concurrent versioning—not merely the visible happy path.

## Partial score strategy
Weighted independent channels (visible suite, placement, replication, hinted handoff, rebalance, restart, concurrent versions, replay interrupt, optimistic put, metrics/audit). Reward equals the sum of passed channel weights (max 1.0). Untouched stubs score near 0; only a ring+handoff design reaches 1.0.

## Anticipated exploits
1. In-memory maps only → defeated by restart reopen of the same SQLite file.
2. Single-node store ignoring RF → defeated by replica_rows == 3 assertions.
3. Dropping writes to DOWN nodes → defeated by hint pending + replay restore.
4. Replay that increments version twice → defeated by idempotent second replay applied==0.
5. Python locks without DB serialization → defeated by multi-connection concurrent PUTs.
6. Partial hint apply on interrupt → defeated by rollback (hints_applied==0 then retry).
7. Reading held-out tests from the image → Dockerfile bakes only app/.
8. Hard-coded reward/output → defeated by random keys/IDs and independent state checks.

## Resources (ZIP task.toml; draft may be higher)
CPU (millis): 2000
Memory (MB): 4096
Storage (MB): 5120
GPU count: 0
Agent timeout (s): 7200
Verifier timeout (s): 600

## Network
Mode: none
Justification: Fully offline after image build. Simulated nodes live in local SQLite; no egress.
