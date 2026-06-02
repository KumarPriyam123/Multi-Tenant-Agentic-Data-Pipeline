"""Data loaders — write DataFrames to tenant-scoped Postgres schemas.

Populated fully in Phase 1.
"""
from __future__ import annotations

from typing import Any

import pandas as pd


def load(df: pd.DataFrame, dest_config: dict[str, Any]) -> None:
    """Write df into the tenant schema table specified by dest_config."""
    raise NotImplementedError("Phase 1")
