"""Core ETL orchestration engine — Airflow-independent.

Drives extract → transform → validate → load from a config dict.
Populated fully in Phase 1.
"""
from __future__ import annotations

from typing import Any


def run_pipeline(config: dict[str, Any]) -> None:
    """Execute a single tenant ETL pipeline from a config dict."""
    raise NotImplementedError("Phase 1")
