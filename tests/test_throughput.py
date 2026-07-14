"""Phase 4 acceptance: per-run metrics + concurrent throughput.

Proves the *mechanism* behind the 50K/day DoD without pushing 50K rows through
pytest every run:
  - the sizing constant collectively exceeds 50K/day (pure check),
  - ETLEngine records one meta.pipeline_runs row per run with correct counts,
  - three tenants run concurrently and SUM(rows_loaded) is observable from the
    metadata table.

The full 50K number is produced by `python scripts/run_simulated_day.py`.
Postgres tests skip automatically when no instance is reachable.
"""
from __future__ import annotations

import os
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date
from pathlib import Path

import pandas as pd
import pytest

from etl_engine.engine import ETLEngine
from scripts.gen_synthetic_data import DEFAULT_ROWS, generate
from scripts.run_simulated_day import _run_one

POSTGRES_DSN = os.environ.get(
    "POSTGRES_DSN", "postgresql://tenant_admin:changeme@localhost:5434/tenant_platform"
)
_TEST_DS = "2099-07-14"  # future date → isolated from real runs


def _postgres_available() -> bool:
    try:
        import psycopg2  # noqa: PLC0415

        psycopg2.connect(POSTGRES_DSN, connect_timeout=2).close()
        return True
    except Exception:
        return False


requires_postgres = pytest.mark.skipif(
    not _postgres_available(), reason="Postgres not reachable — run docker-compose up -d"
)


# ---------------------------------------------------------------------------
# Pure sizing invariant (no DB)
# ---------------------------------------------------------------------------

def test_default_volume_exceeds_50k_per_day() -> None:
    assert sum(DEFAULT_ROWS.values()) >= 50_000


def test_generator_writes_partitioned_files(tmp_path: Path) -> None:
    written = generate({"tenant_a": 50}, days=2, start=date(2099, 1, 2), base=tmp_path)
    assert written["tenant_a"] == 100
    assert (tmp_path / "tenant_a" / "input" / "2099-01-02.csv").exists()
    assert (tmp_path / "tenant_a" / "input" / "2099-01-01.csv").exists()
    df = pd.read_csv(tmp_path / "tenant_a" / "input" / "2099-01-02.csv")
    assert set(df.columns) == {"e-mail", "amt", "age", "order_id"}
    assert df["order_id"].is_unique


# ---------------------------------------------------------------------------
# Metrics recording (requires DB)
# ---------------------------------------------------------------------------

def _cleanup(dag_run_prefix: str) -> None:
    import psycopg2  # noqa: PLC0415

    with psycopg2.connect(POSTGRES_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM meta.pipeline_runs WHERE dag_run_id LIKE %s",
                (dag_run_prefix + "%",),
            )
        conn.commit()


@requires_postgres
def test_engine_records_pipeline_run(tmp_path: Path) -> None:
    import psycopg2  # noqa: PLC0415

    csv = tmp_path / "in.csv"
    csv.write_text("email,amount\na@x.com,10.0\nb@x.com,20.0\n")
    cfg = {
        "tenant_id": "tenant_metrics_test",
        "pipeline": {
            "extract": {"type": "csv", "path": str(csv)},
            "transform": [{"op": "cast", "columns": {"amount": "float"}}],
            "load": {
                "type": "postgres",
                "table": "tenant_metrics_test.records",
                "mode": "replace",
                "conn_str": POSTGRES_DSN,
            },
        },
    }
    dag_run_id = "unittest-metrics-01"
    _cleanup(dag_run_id)
    metrics = ETLEngine(cfg, run_ctx={"dag_run_id": dag_run_id}).run()
    assert metrics["loaded"] == 2

    with psycopg2.connect(POSTGRES_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """SELECT status, rows_extracted, rows_loaded, finished_at
                   FROM meta.pipeline_runs WHERE dag_run_id = %s""",
                (dag_run_id,),
            )
            row = cur.fetchone()
    assert row is not None, "no pipeline_runs row recorded"
    status, ext, loaded, finished = row
    assert status == "success"
    assert ext == 2 and loaded == 2
    assert finished is not None
    _cleanup(dag_run_id)


@requires_postgres
def test_concurrent_throughput_observable(tmp_path: Path) -> None:
    import psycopg2  # noqa: PLC0415

    rows = {tid: 300 for tid in DEFAULT_ROWS}  # small: 900 total, fast
    generate(rows, days=1, start=date.fromisoformat(_TEST_DS), base=tmp_path)
    prefix = f"simday-{_TEST_DS}-"
    _cleanup(prefix)

    results = []
    with ThreadPoolExecutor(max_workers=3) as pool:
        futs = {
            pool.submit(_run_one, tid, _TEST_DS, str(tmp_path), POSTGRES_DSN): tid
            for tid in DEFAULT_ROWS
        }
        for fut in as_completed(futs):
            results.append(fut.result())

    loaded_reported = sum(r["loaded"] for r in results)

    with psycopg2.connect(POSTGRES_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """SELECT COUNT(*), COALESCE(SUM(rows_loaded), 0)
                   FROM meta.pipeline_runs WHERE dag_run_id LIKE %s""",
                (prefix + "%",),
            )
            run_count, loaded_db = cur.fetchone()

    assert run_count == 3, f"expected 3 recorded runs, got {run_count}"
    assert loaded_db == loaded_reported, "DB sum must match reported loaded rows"
    assert loaded_db > 0
    _cleanup(prefix)
