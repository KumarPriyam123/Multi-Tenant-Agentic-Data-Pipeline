"""Validate tenant config and create its Postgres schema + Airflow connection.

Idempotent — safe to run multiple times.
Usage: python scripts/onboard_tenant.py <tenant_id>

Populated fully in Phase 3.
"""
from __future__ import annotations
