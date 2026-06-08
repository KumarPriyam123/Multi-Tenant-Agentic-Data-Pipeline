"""Validate tenant config and scaffold its Postgres schema + Airflow resources.

Idempotent — safe to run multiple times.
Usage: python scripts/onboard_tenant.py <tenant_id>

Environment variables:
  POSTGRES_DSN      — defaults to localhost dev DSN
  AIRFLOW_API_URL   — defaults to http://localhost:8080/api/v1
  AIRFLOW_API_USER  — defaults to admin
  AIRFLOW_API_PASS  — defaults to admin
  AIRFLOW_DB_HOST   — hostname used inside Docker for Airflow connections (default: postgres)
"""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path
from urllib.parse import urlparse

_TENANTS_DIR = Path(__file__).parent.parent / "tenants"
_POSTGRES_DSN = os.environ.get(
    "POSTGRES_DSN",
    "postgresql://tenant_admin:changeme@localhost:5434/tenant_platform",
)
_AIRFLOW_API = os.environ.get("AIRFLOW_API_URL", "http://localhost:8080/api/v1")
_AIRFLOW_AUTH = (
    os.environ.get("AIRFLOW_API_USER", "admin"),
    os.environ.get("AIRFLOW_API_PASS", "admin"),
)
# Airflow connections reference the Docker-internal hostname, not localhost
_DB_DOCKER_HOST = os.environ.get("AIRFLOW_DB_HOST", "postgres")


# ---------------------------------------------------------------------------
# Steps
# ---------------------------------------------------------------------------

def _load_and_validate(tenant_id: str) -> dict:
    sys.path.insert(0, str(Path(__file__).parent.parent))
    from config.schema import validate_tenant_config  # noqa: PLC0415

    path = _TENANTS_DIR / f"{tenant_id}.json"
    if not path.exists():
        sys.exit(f"[ERROR] Config not found: {path}")
    cfg = json.loads(path.read_text())
    try:
        validate_tenant_config(cfg)
    except Exception as exc:
        sys.exit(f"[ERROR] Config invalid:\n  {exc}")
    print(f"  [OK] Config validated: {path.name}")
    return cfg


def _create_postgres_schema(tenant_id: str) -> None:
    import psycopg2  # noqa: PLC0415

    with psycopg2.connect(_POSTGRES_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {tenant_id}")
        conn.commit()
    print(f"  [OK] Postgres schema '{tenant_id}' ensured")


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


def _upsert_connection(conn_id: str) -> None:
    import requests  # noqa: PLC0415

    parsed = urlparse(_POSTGRES_DSN)
    body = {
        "connection_id": conn_id,
        "conn_type": "postgres",
        "host": _DB_DOCKER_HOST,
        "login": parsed.username,
        "password": parsed.password,
        "schema": parsed.path.lstrip("/"),
        "port": parsed.port or 5432,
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


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def onboard(tenant_id: str) -> None:
    print(f"\nOnboarding: {tenant_id}")

    cfg = _load_and_validate(tenant_id)
    res = cfg["resources"]
    conn_id = cfg["pipeline"]["load"].get("conn_id", f"{tenant_id}_db")

    _create_postgres_schema(tenant_id)

    try:
        _upsert_pool(res["pool"], res["pool_slots"])
        _upsert_connection(conn_id)
    except OSError:
        print(
            f"  [WARN] Airflow API not reachable at {_AIRFLOW_API}\n"
            "         Pool and connection skipped — re-run once Airflow is up."
        )
    except Exception as exc:
        print(f"  [WARN] Airflow API error: {exc}")

    print(f"Done: {tenant_id!r}\n")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("Usage: python scripts/onboard_tenant.py <tenant_id>")
    onboard(sys.argv[1])
