SCHEMA_SQL = """
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS nodes (
    node_id TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    generation INTEGER NOT NULL DEFAULT 1,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS vnodes (
    vnode_id TEXT PRIMARY KEY,
    node_id TEXT NOT NULL REFERENCES nodes(node_id),
    token INTEGER NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS replica_rows (
    node_id TEXT NOT NULL,
    key TEXT NOT NULL,
    value_json TEXT NOT NULL,
    version INTEGER NOT NULL,
    updated_at REAL NOT NULL,
    PRIMARY KEY(node_id, key)
);

CREATE TABLE IF NOT EXISTS hints (
    hint_id TEXT PRIMARY KEY,
    target_node_id TEXT NOT NULL,
    key TEXT NOT NULL,
    value_json TEXT NOT NULL,
    version INTEGER NOT NULL,
    created_at REAL NOT NULL,
    applied INTEGER NOT NULL DEFAULT 0,
    UNIQUE(target_node_id, key, version)
);

CREATE TABLE IF NOT EXISTS hint_leases (
    target_node_id TEXT PRIMARY KEY,
    worker_id TEXT NOT NULL,
    expires_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS rebalance_jobs (
    job_id TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    lease_owner TEXT,
    lease_expires_at REAL,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS audit_events (
    event_id TEXT PRIMARY KEY,
    action TEXT NOT NULL,
    entity_id TEXT,
    detail TEXT NOT NULL,
    created_at REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_hints_pending ON hints(target_node_id, applied, created_at);
CREATE INDEX IF NOT EXISTS idx_replicas_key ON replica_rows(key);
"""
