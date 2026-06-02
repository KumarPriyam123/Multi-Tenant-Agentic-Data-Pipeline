"""Dynamic DAG factory — generates one Airflow DAG per tenant JSON file.

Populated fully in Phase 3. Airflow imports are intentionally kept here
(never in etl_engine/).
"""
from __future__ import annotations
