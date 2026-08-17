from fastapi import FastAPI


def create_app(*args, **kwargs):
    """Incomplete starter — implement the consistent-hash hinted-handoff cluster."""
    app = FastAPI(title="Consistent-Hash Hinted-Handoff Cluster (incomplete)")

    @app.get("/health")
    def health():
        return {"status": "ok"}

    @app.get("/metrics")
    def metrics():
        return {
            "nodes_up": 0,
            "nodes_down": 0,
            "vnodes": 0,
            "replica_rows": 0,
            "hints_pending": 0,
            "hints_applied": 0,
            "rebalances_succeeded": 0,
            "audit_events": 0,
        }

    return app
