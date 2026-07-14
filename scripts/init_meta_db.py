"""Apply the meta.* schema to a live Postgres (idempotent).

The docker init script only runs on a fresh volume; use this to migrate an
already-initialised database. Safe to run repeatedly.

Usage:
    python scripts/init_meta_db.py
    POSTGRES_DSN=postgresql://user:pass@host:5432/db python scripts/init_meta_db.py
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from etl_engine.metrics import ensure_meta  # noqa: E402

_DSN = os.environ.get(
    "POSTGRES_DSN", "postgresql://tenant_admin:changeme@localhost:5434/tenant_platform"
)


def main() -> None:
    import psycopg2  # noqa: PLC0415

    print(f"Applying meta.* schema -> {_DSN}")
    with psycopg2.connect(_DSN, connect_timeout=5) as conn:
        ensure_meta(conn)
    print("  [OK] meta schema + tables ensured")


if __name__ == "__main__":
    main()
