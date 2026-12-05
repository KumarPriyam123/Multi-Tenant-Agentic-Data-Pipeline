"""Validate a tenant config and scaffold everything it needs (architecture §10.3).

Idempotent — safe to run multiple times.
Usage: python scripts/onboard_tenant.py <tenant_id> [--sample path.csv]

Steps (each fails fast with a precise message):
  1. Load-time gate: JSON Schema + tenant scope + file-name identity
     (config/loader.py — the same gate the DAG factory uses).
  2. Sandbox dry-run of the config on a small data sample (agents/sandbox.py):
     the real engine, side-effect-free. Sample = --sample, else the newest CSV
     in $DATA_DIR/<tenant_id>/input/. Skipped with a warning if neither exists.
  3. Postgres: CREATE SCHEMA <tenant_id> + upsert the meta.tenants registry row.
  4. Airflow (best-effort): per-tenant pool + connection via the REST API.
     The DAG itself needs no step: the factory discovers the JSON file on its
     next DAG-folder scan.

Environment variables:
  POSTGRES_DSN      — defaults to localhost dev DSN
  DATA_DIR          — local storage root (default ./data)
  TENANTS_DIR       — tenant config dir (default ./tenants)
  AIRFLOW_API_URL   — defaults to http://localhost:8080/api/v1
  AIRFLOW_API_USER  — defaults to admin
  AIRFLOW_API_PASS  — defaults to admin
  AIRFLOW_DB_HOST   — hostname used inside Docker for Airflow connections (default: postgres)
"""
from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

sys.path.insert(0, str(Path(__file__).parent.parent))

from config.loader import TenantConfigError, load_tenant_config  # noqa: E402

_ROOT = Path(__file__).parent.parent
_DEFAULT_DSN = "postgresql://tenant_admin:changeme@localhost:5434/tenant_platform"
_AIRFLOW_API = os.environ.get("AIRFLOW_API_URL", "http://localhost:8080/api/v1")
_AIRFLOW_AUTH = (
    os.environ.get("AIRFLOW_API_USER", "admin"),
    os.environ.get("AIRFLOW_API_PASS", "admin"),
)
# Airflow connections reference the Docker-internal hostname, not localhost
_DB_DOCKER_HOST = os.environ.get("AIRFLOW_DB_HOST", "postgres")


class OnboardingError(RuntimeError):
    """Onboarding stopped: the config is not safe to go live."""


def _tenants_dir() -> Path:
    return Path(os.environ.get("TENANTS_DIR", _ROOT / "tenants"))


def _data_dir() -> Path:
    return Path(os.environ.get("DATA_DIR", "data"))


# ---------------------------------------------------------------------------
# Steps
# ---------------------------------------------------------------------------

def _load_and_validate(tenant_id: str, tenants_dir: Path) -> dict[str, Any]:
    path = tenants_dir / f"{tenant_id}.json"
    if not path.exists():
        raise OnboardingError(f"config not found: {path}")
    try:
        cfg = load_tenant_config(path)
    except TenantConfigError as exc:
        raise OnboardingError(f"config invalid: {exc}") from exc
    print(f"  [OK] Config validated (schema + tenant scope): {path.name}")
    return cfg


def _find_sample(tenant_id: str, sample: Path | None) -> Path | None:
    if sample is not None:
        if not sample.exists():
            raise OnboardingError(f"sample not found: {sample}")
        return sample
    inputs = sorted((_data_dir() / tenant_id / "input").glob("*.csv"))
    return inputs[-1] if inputs else None


def _dry_run(cfg: dict[str, Any], sample: Path | None) -> dict[str, int] | None:
    from agents.sandbox import dry_run  # noqa: PLC0415
    import pandas as pd  # noqa: PLC0415

    if sample is None:
        print("  [WARN] No sample data found - dry-run skipped "
              "(pass --sample or drop a CSV in $DATA_DIR/<tenant>/input/)")
        return None
    try:
        metrics = dry_run(cfg, pd.read_csv(sample, nrows=200))
    except Exception as exc:  # noqa: BLE001 — any engine error means not safe to go live
        raise OnboardingError(f"dry-run failed on {sample.name}: {type(exc).__name__}: {exc}") from exc
    print(f"  [OK] Dry-run on {sample.name}: {metrics}")
    return metrics


def _scaffold_postgres(cfg: dict[str, Any], dsn: str) -> None:
    import psycopg2  # noqa: PLC0415
    from psycopg2 import sql  # noqa: PLC0415
    from psycopg2.extras import Json  # noqa: PLC0415

    from etl_engine.metrics import ensure_meta  # noqa: PLC0415

    tid = cfg["tenant_id"]
    with psycopg2.connect(dsn, connect_timeout=5) as conn:
        ensure_meta(conn)
        with conn.cursor() as cur:
            cur.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(tid)))
            cur.execute(
                """INSERT INTO meta.tenants (tenant_id, display_name, schedule, auto_fix, active)
                   VALUES (%s, %s, %s, %s, true)
                   ON CONFLICT (tenant_id) DO UPDATE
                   SET display_name = EXCLUDED.display_name,
                       schedule     = EXCLUDED.schedule,
                       auto_fix     = EXCLUDED.auto_fix,
                       active       = true""",
                (tid, cfg.get("display_name", ""), cfg["schedule"], Json(cfg.get("auto_fix", {}))),
            )
        conn.commit()
    print(f"  [OK] Postgres schema '{tid}' + meta.tenants row ensured")


def _upsert_pool(pool_name: str, slots: int) -> None:
    import requests  # noqa: PLC0415

    body = {"name": pool_name, "slots": slots, "description": f"{pool_name} (auto-created)"}
    url_item = f"{_AIRFLOW_API}/pools/{pool_name}"

    resp = requests.get(url_item, auth=_AIRFLOW_AUTH, timeout=5)
    if resp.status_code == 200:
        requests.patch(url_item, json=body, auth=_AIRFLOW_AUTH, timeout=5).raise_for_status()
        print(f"  [OK] Pool '{pool_name}' updated ({slots} slots)")
    else:
        requests.post(
            f"{_AIRFLOW_API}/pools", json=body, auth=_AIRFLOW_AUTH, timeout=5
        ).raise_for_status()
        print(f"  [OK] Pool '{pool_name}' created ({slots} slots)")


def _upsert_connection(conn_id: str, dsn: str) -> None:
    import requests  # noqa: PLC0415

    parsed = urlparse(dsn)
    body = {
        "connection_id": conn_id,
        "conn_type": "postgres",
        "host": _DB_DOCKER_HOST,
        "login": parsed.username,
        "password": parsed.password,
        "schema": parsed.path.lstrip("/"),
        "port": 5432,  # container-internal port, not the host-mapped one
    }
    url_item = f"{_AIRFLOW_API}/connections/{conn_id}"

    resp = requests.get(url_item, auth=_AIRFLOW_AUTH, timeout=5)
    if resp.status_code == 200:
        requests.patch(url_item, json=body, auth=_AIRFLOW_AUTH, timeout=5).raise_for_status()
        print(f"  [OK] Airflow connection '{conn_id}' updated")
    else:
        requests.post(
            f"{_AIRFLOW_API}/connections", json=body, auth=_AIRFLOW_AUTH, timeout=5
        ).raise_for_status()
        print(f"  [OK] Airflow connection '{conn_id}' created")


def _register_airflow(cfg: dict[str, Any], dsn: str) -> bool:
    """Best-effort: pool + connection. Returns True if both were registered."""
    res = cfg["resources"]
    conn_id = cfg["pipeline"]["load"].get("conn_id", f"{cfg['tenant_id']}_db")
    try:
        _upsert_pool(res["pool"], res["pool_slots"])
        _upsert_connection(conn_id, dsn)
        return True
    except ImportError:
        print("  [WARN] 'requests' not installed - pool/connection skipped")
    except Exception as exc:  # noqa: BLE001 — Airflow may simply not be up yet
        print(f"  [WARN] Airflow API not reachable at {_AIRFLOW_API} ({type(exc).__name__})\n"
              "         Pool and connection skipped - re-run once Airflow is up.")
    return False


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def onboard(
    tenant_id: str,
    *,
    tenants_dir: Path | None = None,
    sample: Path | None = None,
    dsn: str | None = None,
    airflow: bool = True,
) -> dict[str, Any]:
    """Run every onboarding step. Raises OnboardingError on the first unsafe step."""
    print(f"\nOnboarding: {tenant_id}")
    dsn = dsn or os.environ.get("POSTGRES_DSN", _DEFAULT_DSN)

    cfg = _load_and_validate(tenant_id, tenants_dir or _tenants_dir())
    dry = _dry_run(cfg, _find_sample(tenant_id, sample))
    _scaffold_postgres(cfg, dsn)
    registered = _register_airflow(cfg, dsn) if airflow else False

    print(f"Done: {tenant_id!r} - DAG 'pipeline_{tenant_id}' appears on the next scan\n")
    return {"config": cfg, "dry_run": dry, "airflow_registered": registered}


def main() -> None:
    p = argparse.ArgumentParser(description="Validate + scaffold one tenant (idempotent)")
    p.add_argument("tenant_id")
    p.add_argument("--sample", type=Path, default=None, help="CSV sample for the dry-run")
    p.add_argument("--no-airflow", action="store_true", help="skip pool/connection registration")
    args = p.parse_args()
    try:
        onboard(args.tenant_id, sample=args.sample, airflow=not args.no_airflow)
    except OnboardingError as exc:
        sys.exit(f"[ERROR] {exc}")


if __name__ == "__main__":
    main()
