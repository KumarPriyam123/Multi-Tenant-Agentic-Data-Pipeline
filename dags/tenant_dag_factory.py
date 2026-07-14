"""Dynamic DAG factory — generates one Airflow DAG per tenant JSON file.

Airflow imports are intentionally confined to this module (invariant 5:
nothing in etl_engine/ may import Airflow).

Pattern:
  • glob tenants/*.json
  • _build_dag() creates one DAG per config
  • register into globals() so Airflow's DAG-folder scanner picks them up
"""
from __future__ import annotations

import json
import os
from datetime import datetime
from pathlib import Path
from typing import Any

from airflow import DAG
from airflow.operators.python import PythonOperator

_TENANTS_DIR = Path(os.environ.get("AIRFLOW_HOME", "/opt/airflow")) / "tenants"


# ---------------------------------------------------------------------------
# Failure callback → agentic layer (Phase 6)
# Lazy import keeps sklearn/agent deps out of DAG-file parsing; the agent is
# only loaded when a task actually fails.
# ---------------------------------------------------------------------------

def _on_failure_agent(context: dict[str, Any]) -> None:
    from agents.callbacks import on_failure_agent  # noqa: PLC0415

    on_failure_agent(context)


# ---------------------------------------------------------------------------
# Seed data for each known tenant (used when no date-partitioned CSV exists)
# ---------------------------------------------------------------------------

_SEEDS: dict[str, dict[str, list]] = {
    "tenant_a": {
        "e-mail":   ["alice@x.com", "bob@x.com", None, "carol@x.com", "dave@x.com"],
        "amt":      ["15.0", "25.0", "10.0", "5.0", "45.0"],
        "age":      ["30", "N/A", "25", "200", "45"],
        "order_id": [1, 2, 3, 4, 5],
    },
    "tenant_b": {
        "shipper":     ["FedEx", "UPS", "DHL"],
        "dest":        ["NYC", "LA", "Chicago"],
        "wt":          ["5.0", "3.0", "7.0"],
        "cost":        ["15.0", "10.0", "20.0"],
        "tracking_id": ["TRK001", "TRK002", "TRK003"],
    },
    "tenant_c": {
        "patient_id":       ["P001", "P002", "P003"],
        "doc":              ["Dr. Smith", "Dr. Jones", "Dr. Lee"],
        "fee_usd":          ["100.0", "150.0", "80.0"],
        "duration_min":     ["30", "45", "20"],
        "appointment_date": ["2024-01-01", "2024-01-01", "2024-01-02"],
    },
}


def _seed_csv(tenant_id: str, path: Path) -> None:
    if tenant_id not in _SEEDS:
        return
    import pandas as pd  # noqa: PLC0415

    pd.DataFrame(_SEEDS[tenant_id]).to_csv(path, index=False)


# ---------------------------------------------------------------------------
# Task callable — module-level so Celery can serialize it
# ---------------------------------------------------------------------------

def _run_etl_task(config_path: str, tenant_id: str, **context: Any) -> dict:
    """Load config, resolve Airflow Connection, seed CSV if absent, run engine."""
    import json as _json  # noqa: PLC0415
    from pathlib import Path as _Path  # noqa: PLC0415

    from airflow.hooks.base import BaseHook  # noqa: PLC0415

    from etl_engine.engine import ETLEngine  # noqa: PLC0415

    cfg = _json.loads(_Path(config_path).read_text())
    ds: str = context["ds"]

    # Resolve Airflow Connection → plain conn_str so ETLEngine stays Airflow-free
    conn_id = cfg["pipeline"]["load"].get("conn_id")
    if conn_id:
        try:
            conn = BaseHook.get_connection(conn_id)
            cfg["pipeline"]["load"]["conn_str"] = (
                f"postgresql://{conn.login}:{conn.password}"
                f"@{conn.host}:{conn.port or 5432}/{conn.schema}"
            )
        except Exception:
            # Connection not yet registered (e.g., before onboard_tenant.py runs);
            # fall through — loader will use POSTGRES_DSN env var as fallback.
            pass

    # Seed input CSV if the date-partitioned file is absent
    input_path = _Path(f"/data/{tenant_id}/input/{ds}.csv")
    if not input_path.exists():
        input_path.parent.mkdir(parents=True, exist_ok=True)
        _seed_csv(tenant_id, input_path)

    run_ctx = {
        "ds": ds,
        "run_id": context.get("run_id", "manual"),
        "dag_run_id": context.get("run_id", "manual"),  # → meta.pipeline_runs.dag_run_id
    }
    metrics = ETLEngine(cfg, run_ctx=run_ctx).run()
    print(f"[{tenant_id}] {ds} → metrics={metrics}")
    return metrics


# ---------------------------------------------------------------------------
# DAG builder
# ---------------------------------------------------------------------------

def _build_dag(cfg: dict[str, Any], config_path: str) -> DAG:
    tid = cfg["tenant_id"]
    res = cfg["resources"]

    dag = DAG(
        dag_id=f"pipeline_{tid}",
        schedule=cfg["schedule"],
        start_date=datetime(2024, 1, 1),
        catchup=False,
        max_active_runs=res["max_active_runs"],
        default_args={
            "retries": 2,
            "on_failure_callback": _on_failure_agent,
        },
        tags=[tid, "etl"],
    )

    with dag:
        PythonOperator(
            task_id="run_etl",
            python_callable=_run_etl_task,
            op_kwargs={"config_path": config_path, "tenant_id": tid},
            pool=res["pool"],
            priority_weight=res.get("priority_weight", 1),
        )

    return dag


# ---------------------------------------------------------------------------
# Auto-register: one DAG per tenant JSON
# ---------------------------------------------------------------------------

for _path in sorted(_TENANTS_DIR.glob("*.json")):
    _cfg = json.loads(_path.read_text())
    globals()[f"dag_{_cfg['tenant_id']}"] = _build_dag(_cfg, str(_path))
