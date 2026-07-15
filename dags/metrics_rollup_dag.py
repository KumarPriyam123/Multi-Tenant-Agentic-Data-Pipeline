"""Nightly metrics rollup DAG — thin wrapper over scripts/rollup_metrics.py.

Keeps the rollup logic in a plain, unit-testable script; the DAG only schedules
it. Runs after the tenant pipelines have populated meta.* for the day.
"""
from __future__ import annotations

from datetime import datetime
from typing import Any

from airflow import DAG
from airflow.operators.python import PythonOperator


def _rollup(**context: Any) -> None:
    from scripts.rollup_metrics import rollup  # noqa: PLC0415

    ds = context["ds"]
    rows = rollup(ds)
    print(f"[rollup] meta.daily_metrics updated for {ds}: {len(rows)} rows")


with DAG(
    dag_id="metrics_rollup",
    schedule="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["meta", "observability"],
):
    PythonOperator(task_id="rollup_daily_metrics", python_callable=_rollup)
