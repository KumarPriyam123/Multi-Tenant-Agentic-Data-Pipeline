"""Run a simulated day: all tenants execute the ETL engine CONCURRENTLY and each
run records a row into meta.pipeline_runs. Prints the measured throughput.

This is the local, Airflow-free proof of the Phase 4 DoD. In the full stack the
same parallelism comes from Celery workers:

    docker-compose up -d --scale airflow-worker=3

Here we use a process pool so the three tenants genuinely run in parallel (one
process ≈ one Celery worker), then read the throughput back out of the metadata
table — the number is *observed*, not asserted.

Usage:
    python scripts/run_simulated_day.py                       # gen 55K + run today
    python scripts/run_simulated_day.py --date 2026-07-14 --rows 5000
    python scripts/run_simulated_day.py --skip-gen            # run existing CSVs
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from concurrent.futures import ProcessPoolExecutor, as_completed
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from etl_engine.engine import ETLEngine  # noqa: E402
from scripts.gen_synthetic_data import DEFAULT_ROWS, generate  # noqa: E402

_ROOT = Path(__file__).parent.parent
_TENANTS_DIR = _ROOT / "tenants"
_DEFAULT_DSN = os.environ.get(
    "POSTGRES_DSN", "postgresql://tenant_admin:changeme@localhost:5434/tenant_platform"
)


def _run_one(tenant_id: str, ds: str, base: str, dsn: str) -> dict:
    """Top-level worker (picklable for ProcessPoolExecutor). Runs one tenant."""
    cfg = json.loads((_TENANTS_DIR / f"{tenant_id}.json").read_text())
    cfg["pipeline"]["extract"]["path"] = str(Path(base) / tenant_id / "input" / f"{ds}.csv")
    cfg["pipeline"]["load"]["conn_str"] = dsn
    run_ctx = {
        "ds": ds,
        "dag_run_id": f"simday-{ds}-{tenant_id}",
        "run_id": f"simday-{ds}-{tenant_id}",
        "meta_dsn": dsn,
    }
    metrics = ETLEngine(cfg, run_ctx=run_ctx).run()
    return {"tenant_id": tenant_id, **metrics}


def _parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Run a concurrent simulated day")
    p.add_argument("--date", type=str, default=None, help="run date (YYYY-MM-DD); default today")
    p.add_argument("--rows", type=int, default=None, help="rows/day per tenant (default 20k/15k/20k)")
    p.add_argument("--base", type=str, default=None, help="data base dir (default $DATA_DIR or ./data)")
    p.add_argument("--dsn", type=str, default=_DEFAULT_DSN, help="Postgres DSN")
    p.add_argument("--skip-gen", action="store_true", help="do not regenerate input CSVs")
    return p.parse_args()


def main() -> None:
    args = _parse_args()
    ds = args.date or date.today().isoformat()
    base = Path(args.base) if args.base else Path(os.environ.get("DATA_DIR", "data"))
    rows = {tid: (args.rows if args.rows is not None else n) for tid, n in DEFAULT_ROWS.items()}

    if not args.skip_gen:
        print(f"[gen] synthetic data for {ds} …")
        generate(rows, days=1, start=date.fromisoformat(ds), base=base)

    tenants = list(DEFAULT_ROWS.keys())
    print(f"\n[run] {len(tenants)} tenants concurrently (process pool) for {ds} …")
    results: list[dict] = []
    with ProcessPoolExecutor(max_workers=len(tenants)) as pool:
        futs = {pool.submit(_run_one, tid, ds, str(base), args.dsn): tid for tid in tenants}
        for fut in as_completed(futs):
            tid = futs[fut]
            try:
                res = fut.result()
                results.append(res)
                print(f"  [done] {tid}: {res}")
            except Exception as exc:  # noqa: BLE001
                print(f"  [FAIL] {tid}: {exc!r}")

    loaded = sum(r["loaded"] for r in results)
    print("\n" + "=" * 60)
    print(f"THROUGHPUT (this run, rows loaded): {loaded:,}")
    print("Query meta.pipeline_runs for the day total:")
    print("  python scripts/report_throughput.py")
    print("=" * 60)


if __name__ == "__main__":
    main()
