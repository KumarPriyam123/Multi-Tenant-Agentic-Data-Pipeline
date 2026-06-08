"""Phase 3 chaos/isolation test.

Triggers all three tenant pipelines concurrently, injects a guaranteed failure
into tenant_b (null tracking_id triggers on_violation=fail), and asserts:
  - tenant_a and tenant_c succeed with exact expected row counts
  - No row carrying a foreign tenant_id appears in a or c schemas
  - tenant_b's failure is fully contained (a/c unaffected, b wrote nothing)
"""
from __future__ import annotations

import json
import os
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import pandas as pd
import pytest

from etl_engine.engine import ETLEngine

POSTGRES_DSN = os.environ.get(
    "POSTGRES_DSN",
    "postgresql://tenant_admin:changeme@localhost:5434/tenant_platform",
)
TENANTS_DIR = Path(__file__).parent.parent / "tenants"


# ---------------------------------------------------------------------------
# Postgres availability gate (shared pattern with test_etl_engine.py)
# ---------------------------------------------------------------------------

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
# Helpers
# ---------------------------------------------------------------------------

def _build_cfg(tenant_id: str, csv_path: Path) -> dict:
    """Load tenant JSON, override extract path + conn_str for the test env."""
    cfg = json.loads((TENANTS_DIR / f"{tenant_id}.json").read_text())
    cfg["pipeline"]["extract"]["path"] = str(csv_path)
    cfg["pipeline"]["load"]["conn_str"] = POSTGRES_DSN
    return cfg


# ---------------------------------------------------------------------------
# Seed data
# ---------------------------------------------------------------------------

# tenant_a: 4 rows, 1 null email → dropped by drop_nulls transform → 3 loaded
_SEED_A = pd.DataFrame({
    "e-mail":   ["alice@x.com", "bob@x.com", None,         "carol@x.com"],
    "amt":      ["10.0",        "20.0",       "5.0",        "15.0"],
    "age":      ["30",          "25",         "35",         "40"],
    "order_id": [1,             2,            3,            4],
})
_EXPECTED_LOADED_A = 3

# tenant_b: 1 row has null tracking_id → validator raises (on_violation=fail)
_SEED_B = pd.DataFrame({
    "shipper":     ["FedEx", "UPS",  "DHL"],
    "dest":        ["NYC",   "LA",   "Chicago"],
    "wt":          ["5.0",   "3.0",  "7.0"],
    "cost":        ["15.0",  "10.0", "20.0"],
    "tracking_id": ["TRK001", None,  "TRK003"],
})

# tenant_c: 5 rows, all unique (patient+date), all valid → 5 loaded
_SEED_C = pd.DataFrame({
    "patient_id":       ["P001",      "P002",      "P003",      "P004",      "P005"],
    "doc":              ["Dr. Smith", "Dr. Jones", "Dr. Smith", "Dr. Lee",   "Dr. Jones"],
    "fee_usd":          ["100.0",     "150.0",     "80.0",      "200.0",     "120.0"],
    "duration_min":     ["30",        "45",        "20",        "60",        "30"],
    "appointment_date": ["2024-01-01","2024-01-01","2024-01-02","2024-01-02","2024-01-03"],
})
_EXPECTED_LOADED_C = 5


# ---------------------------------------------------------------------------
# Isolation test
# ---------------------------------------------------------------------------

@requires_postgres
def test_tenant_isolation(tmp_path: Path) -> None:
    import psycopg2  # noqa: PLC0415

    # Write seed CSVs to isolated temp dir
    a_csv = tmp_path / "a.csv"
    b_csv = tmp_path / "b.csv"
    c_csv = tmp_path / "c.csv"
    _SEED_A.to_csv(a_csv, index=False)
    _SEED_B.to_csv(b_csv, index=False)
    _SEED_C.to_csv(c_csv, index=False)

    cfg_a = _build_cfg("tenant_a", a_csv)
    cfg_b = _build_cfg("tenant_b", b_csv)
    cfg_c = _build_cfg("tenant_c", c_csv)
    run_ctx = {"ds": "2099-01-01", "run_id": "isolation-test"}

    # Clean slate — drop tables so row counts are exact
    with psycopg2.connect(POSTGRES_DSN) as conn:
        with conn.cursor() as cur:
            for tid in ("tenant_a", "tenant_b", "tenant_c"):
                cur.execute(f"CREATE SCHEMA IF NOT EXISTS {tid}")
                cur.execute(f'DROP TABLE IF EXISTS {tid}."records"')
        conn.commit()

    # ---- Concurrent execution ----
    results: dict[str, dict] = {}
    exceptions: dict[str, Exception] = {}

    engines = {
        "tenant_a": ETLEngine(cfg_a, run_ctx),
        "tenant_b": ETLEngine(cfg_b, run_ctx),
        "tenant_c": ETLEngine(cfg_c, run_ctx),
    }

    with ThreadPoolExecutor(max_workers=3) as pool:
        future_to_tid = {pool.submit(eng.run): tid for tid, eng in engines.items()}
        for fut in as_completed(future_to_tid):
            tid = future_to_tid[fut]
            try:
                results[tid] = fut.result()
            except Exception as exc:
                exceptions[tid] = exc

    # ---- Assertions ----

    # 1. Failure containment: b failed, a and c succeeded
    assert "tenant_b" in exceptions, "tenant_b should have raised ValueError"
    assert isinstance(exceptions["tenant_b"], ValueError), (
        f"Expected ValueError, got {type(exceptions['tenant_b'])}"
    )
    assert "tenant_a" not in exceptions, (
        f"tenant_a should not have failed: {exceptions.get('tenant_a')}"
    )
    assert "tenant_c" not in exceptions, (
        f"tenant_c should not have failed: {exceptions.get('tenant_c')}"
    )

    # 2. Exact row counts
    assert results["tenant_a"]["loaded"] == _EXPECTED_LOADED_A, (
        f"tenant_a loaded {results['tenant_a']['loaded']}, expected {_EXPECTED_LOADED_A}"
    )
    assert results["tenant_c"]["loaded"] == _EXPECTED_LOADED_C, (
        f"tenant_c loaded {results['tenant_c']['loaded']}, expected {_EXPECTED_LOADED_C}"
    )

    # 3. No cross-tenant data leakage
    with psycopg2.connect(POSTGRES_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(
                'SELECT COUNT(*) FROM tenant_a."records" WHERE tenant_id != %s',
                ("tenant_a",),
            )
            leak_a = cur.fetchone()[0]
            assert leak_a == 0, f"{leak_a} foreign rows found in tenant_a.records"

            cur.execute(
                'SELECT COUNT(*) FROM tenant_c."records" WHERE tenant_id != %s',
                ("tenant_c",),
            )
            leak_c = cur.fetchone()[0]
            assert leak_c == 0, f"{leak_c} foreign rows found in tenant_c.records"

    # 4. tenant_b's failure stopped the pipeline before any load
    with psycopg2.connect(POSTGRES_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """SELECT COUNT(*) FROM information_schema.tables
                   WHERE table_schema = 'tenant_b' AND table_name = 'records'""",
            )
            b_exists = cur.fetchone()[0] > 0
            if b_exists:
                cur.execute('SELECT COUNT(*) FROM tenant_b."records"')
                b_rows = cur.fetchone()[0]
                assert b_rows == 0, (
                    f"tenant_b wrote {b_rows} rows despite validator raising"
                )
