"""Per-run metrics recorder → meta.pipeline_runs (architecture.md §7.1).

Airflow-independent (invariant 5): pure psycopg2. Recording is *best-effort*:
if no DSN is resolvable or Postgres is unreachable, recording is silently
skipped so the ETL engine stays unit-testable without a database.

The DDL mirrors docker/init-meta-schema.sql and is applied IF NOT EXISTS, so a
run against an older volume self-heals the meta schema.
"""
from __future__ import annotations

import os
from datetime import datetime, timezone
from typing import Any

# Minimal subset of meta.* needed to record a run. Kept in sync with
# docker/init-meta-schema.sql; every statement is idempotent.
_META_DDL = """
CREATE SCHEMA IF NOT EXISTS meta;

CREATE TABLE IF NOT EXISTS meta.tenants (
    tenant_id     TEXT PRIMARY KEY,
    display_name  TEXT NOT NULL DEFAULT '',
    schedule      TEXT NOT NULL DEFAULT '',
    auto_fix      JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at    TIMESTAMPTZ DEFAULT now(),
    active        BOOLEAN DEFAULT true
);

CREATE TABLE IF NOT EXISTS meta.pipeline_runs (
    run_id           BIGSERIAL PRIMARY KEY,
    tenant_id        TEXT REFERENCES meta.tenants(tenant_id),
    dag_run_id       TEXT NOT NULL,
    started_at       TIMESTAMPTZ NOT NULL,
    finished_at      TIMESTAMPTZ,
    status           TEXT NOT NULL,
    rows_extracted   INT,
    rows_loaded      INT,
    rows_quarantined INT
);

CREATE INDEX IF NOT EXISTS ix_pipeline_runs_started
    ON meta.pipeline_runs (started_at);
CREATE INDEX IF NOT EXISTS ix_pipeline_runs_tenant
    ON meta.pipeline_runs (tenant_id);
"""

_DEFAULT_DSN = "postgresql://tenant_admin:changeme@localhost:5434/tenant_platform"


def resolve_dsn(config: dict[str, Any], run_ctx: dict[str, Any]) -> str | None:
    """Pick the metadata DSN: run_ctx override → load conn_str → POSTGRES_DSN env.

    Returns None when nothing usable is found (recording is then skipped).
    """
    dsn = run_ctx.get("meta_dsn")
    if dsn:
        return dsn
    load_cfg = config.get("pipeline", {}).get("load", {})
    if load_cfg.get("type") == "postgres" and load_cfg.get("conn_str"):
        return load_cfg["conn_str"]
    return os.environ.get("POSTGRES_DSN", _DEFAULT_DSN)


def ensure_meta(conn: Any) -> None:
    """Create the meta schema + tables IF NOT EXISTS (self-healing)."""
    with conn.cursor() as cur:
        cur.execute(_META_DDL)
    conn.commit()


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def record_run(
    dsn: str | None,
    tenant_id: str,
    dag_run_id: str,
    started_at: datetime,
    finished_at: datetime,
    status: str,
    metrics: dict[str, int],
) -> int | None:
    """Insert one meta.pipeline_runs row. Best-effort; returns run_id or None.

    Upserts a minimal meta.tenants row first to satisfy the FK. Any DB error
    (unreachable, permissions, missing meta) is swallowed so a metrics-recording
    failure never breaks a pipeline run.
    """
    if not dsn:
        return None
    try:
        import psycopg2  # noqa: PLC0415

        with psycopg2.connect(dsn, connect_timeout=3) as conn:
            ensure_meta(conn)
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO meta.tenants (tenant_id) VALUES (%s) "
                    "ON CONFLICT (tenant_id) DO NOTHING",
                    (tenant_id,),
                )
                cur.execute(
                    """INSERT INTO meta.pipeline_runs
                        (tenant_id, dag_run_id, started_at, finished_at, status,
                         rows_extracted, rows_loaded, rows_quarantined)
                       VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                       RETURNING run_id""",
                    (
                        tenant_id,
                        dag_run_id,
                        started_at,
                        finished_at,
                        status,
                        metrics.get("extracted"),
                        metrics.get("loaded"),
                        metrics.get("quarantined"),
                    ),
                )
                run_id = cur.fetchone()[0]
            conn.commit()
        return run_id
    except Exception:
        return None
