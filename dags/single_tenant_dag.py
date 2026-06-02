"""Hand-wired DAG for tenant_a — Phase 2 proof of concept.

Replaced in Phase 3 by the dynamic factory that generates one DAG per tenant.
Uses conn_str from POSTGRES_DSN env var (no Airflow Connection needed yet).
Seeds sample input data if the date-partitioned file is absent.
"""
from __future__ import annotations

import json
import os
from datetime import datetime
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator

_TENANTS_DIR = Path(os.environ.get("AIRFLOW_HOME", "/opt/airflow")) / "tenants"
_POSTGRES_DSN = os.environ.get(
    "POSTGRES_DSN",
    "postgresql://tenant_admin:changeme@postgres:5432/tenant_platform",
)


def _run_tenant_a(**context: dict) -> dict:
    import pandas as pd
    from etl_engine.engine import ETLEngine

    ds: str = context["ds"]

    # Seed a small synthetic CSV if the date-partitioned input file is absent.
    input_path = Path(f"/data/tenant_a/input/{ds}.csv")
    if not input_path.exists():
        input_path.parent.mkdir(parents=True, exist_ok=True)
        # Clean happy-path data: null email → dropped, age 200 → quarantined,
        # rest load successfully. (Deliberately-broken inputs arrive in Phase 6.)
        pd.DataFrame(
            {
                "e-mail": ["alice@x.com", "bob@x.com", None, "carol@x.com", "dave@x.com"],
                "amt": ["15.0", "25.0", "10.0", "5.0", "45.0"],
                "age": ["30", "N/A", "25", "200", "45"],
                "order_id": [1, 2, 3, 4, 5],
            }
        ).to_csv(input_path, index=False)

    config = json.loads((_TENANTS_DIR / "tenant_a.json").read_text())

    # Phase 2: use conn_str directly; Phase 3+ uses Airflow Connections.
    config["pipeline"]["load"]["conn_str"] = _POSTGRES_DSN

    run_ctx = {"ds": ds, "run_id": context.get("run_id", "manual")}
    metrics = ETLEngine(config, run_ctx=run_ctx).run()
    print(f"[tenant_a] {ds} → metrics={metrics}")
    return metrics


with DAG(
    dag_id="pipeline_tenant_a",
    schedule="@hourly",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["tenant_a", "etl", "phase2"],
) as dag:
    run_etl = PythonOperator(
        task_id="run_etl",
        python_callable=_run_tenant_a,
    )
