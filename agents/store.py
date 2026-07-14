"""Metadata reads/writes for the agentic layer.

Reads:  read_tenant_config, last_run_metrics
Writes: record_error_event, record_fix_proposal
        (ensure_agent_tables creates meta.error_events / meta.fix_proposals)

The escalation "human queue" is simply meta.fix_proposals rows with
outcome='escalated' (architecture §6.5.6 / §10.2). All writes are best-effort:
a metadata failure must never crash the failure callback.
"""
from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from etl_engine.metrics import ensure_meta

_DEFAULT_DSN = "postgresql://tenant_admin:changeme@localhost:5434/tenant_platform"

_AGENT_DDL = """
CREATE TABLE IF NOT EXISTS meta.error_events (
    event_id           BIGSERIAL PRIMARY KEY,
    tenant_id          TEXT REFERENCES meta.tenants(tenant_id),
    run_id             BIGINT REFERENCES meta.pipeline_runs(run_id),
    occurred_at        TIMESTAMPTZ DEFAULT now(),
    log_excerpt        TEXT,
    predicted_category TEXT,
    true_category      TEXT,
    resolved_at        TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS meta.fix_proposals (
    proposal_id   BIGSERIAL PRIMARY KEY,
    event_id      BIGINT REFERENCES meta.error_events(event_id),
    root_cause    TEXT,
    fix           TEXT,
    fix_type      TEXT,
    config_patch  JSONB,
    confidence    NUMERIC,
    outcome       TEXT,
    decided_at    TIMESTAMPTZ
);
"""


def _dsn() -> str:
    return os.environ.get("POSTGRES_DSN", _DEFAULT_DSN)


def _tenants_dir() -> Path:
    override = os.environ.get("TENANTS_DIR")
    if override:
        return Path(override)
    repo_local = Path(__file__).parent.parent / "tenants"
    if repo_local.exists():
        return repo_local
    return Path("/opt/airflow/tenants")


# ---------------------------------------------------------------------------
# Reads
# ---------------------------------------------------------------------------

def read_tenant_config(tenant_id: str) -> dict[str, Any]:
    """Load a tenant's JSON config (the single source of truth)."""
    path = _tenants_dir() / f"{tenant_id}.json"
    return json.loads(path.read_text())


def last_run_metrics(tenant_id: str) -> dict[str, Any] | None:
    """Most recent meta.pipeline_runs row for the tenant, or None."""
    try:
        import psycopg2  # noqa: PLC0415

        with psycopg2.connect(_dsn(), connect_timeout=3) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """SELECT run_id, status, rows_extracted, rows_loaded,
                              rows_quarantined, started_at, finished_at
                       FROM meta.pipeline_runs
                       WHERE tenant_id = %s
                       ORDER BY started_at DESC LIMIT 1""",
                    (tenant_id,),
                )
                row = cur.fetchone()
        if not row:
            return None
        keys = ["run_id", "status", "rows_extracted", "rows_loaded",
                "rows_quarantined", "started_at", "finished_at"]
        return dict(zip(keys, row))
    except Exception:
        return None


# ---------------------------------------------------------------------------
# Writes (best-effort)
# ---------------------------------------------------------------------------

def _ensure(conn: Any) -> None:
    ensure_meta(conn)  # meta.tenants + meta.pipeline_runs
    with conn.cursor() as cur:
        cur.execute(_AGENT_DDL)
    conn.commit()


def record_error_event(
    diag_ctx: dict[str, Any],
    category: str,
    run_id: int | None = None,
) -> int | None:
    """Persist one meta.error_events row; returns event_id (or None on failure)."""
    tenant_id = diag_ctx.get("tenant_id", "unknown")
    try:
        import psycopg2  # noqa: PLC0415

        with psycopg2.connect(_dsn(), connect_timeout=3) as conn:
            _ensure(conn)
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO meta.tenants (tenant_id) VALUES (%s) "
                    "ON CONFLICT (tenant_id) DO NOTHING",
                    (tenant_id,),
                )
                cur.execute(
                    """INSERT INTO meta.error_events
                        (tenant_id, run_id, log_excerpt, predicted_category)
                       VALUES (%s, %s, %s, %s) RETURNING event_id""",
                    (
                        tenant_id,
                        run_id,
                        str(diag_ctx.get("exception", "")) + "\n"
                        + str(diag_ctx.get("log_excerpt", "")),
                        category,
                    ),
                )
                event_id = cur.fetchone()[0]
            conn.commit()
        return event_id
    except Exception:
        return None


def record_fix_proposal(
    event_id: int | None,
    proposal: dict[str, Any],
    outcome: str,
) -> int | None:
    """Persist one meta.fix_proposals row; returns proposal_id (or None)."""
    try:
        import psycopg2  # noqa: PLC0415
        from psycopg2.extras import Json  # noqa: PLC0415

        with psycopg2.connect(_dsn(), connect_timeout=3) as conn:
            _ensure(conn)
            with conn.cursor() as cur:
                patch = proposal.get("config_patch")
                cur.execute(
                    """INSERT INTO meta.fix_proposals
                        (event_id, root_cause, fix, fix_type, config_patch,
                         confidence, outcome, decided_at)
                       VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                       RETURNING proposal_id""",
                    (
                        event_id,
                        proposal.get("root_cause", ""),
                        proposal.get("fix", ""),
                        proposal.get("fix_type", "UNKNOWN"),
                        Json(patch) if patch is not None else None,
                        proposal.get("confidence", 0.0),
                        outcome,
                        datetime.now(tz=timezone.utc),
                    ),
                )
                proposal_id = cur.fetchone()[0]
            conn.commit()
        return proposal_id
    except Exception:
        return None
