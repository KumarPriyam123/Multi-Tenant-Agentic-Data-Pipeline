"""Data extractors keyed by source type.

Each extractor receives a source config and returns a pandas DataFrame.
Populated fully in Phase 1.
"""
from __future__ import annotations

from typing import Any

import pandas as pd


def extract(source_config: dict[str, Any]) -> pd.DataFrame:
    """Dispatch to the correct extractor based on source_config['type']."""
    raise NotImplementedError("Phase 1")
