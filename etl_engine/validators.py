"""Row-level and schema validation for pipeline data.

Populated fully in Phase 1.
"""
from __future__ import annotations

from typing import Any

import pandas as pd


def validate(df: pd.DataFrame, rules: list[dict[str, Any]]) -> pd.DataFrame:
    """Apply validation rules; raise ValueError on breach. Returns df unchanged."""
    raise NotImplementedError("Phase 1")
