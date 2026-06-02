"""Transform-op registry.

Register a new operation with @op("name"). Never add if/elif dispatch chains.
Populated fully in Phase 1.
"""
from __future__ import annotations

from typing import Any, Callable

import pandas as pd

_REGISTRY: dict[str, Callable[..., pd.DataFrame]] = {}


def op(name: str) -> Callable:
    """Decorator that registers a transform operation by name."""
    def decorator(fn: Callable) -> Callable:
        _REGISTRY[name] = fn
        return fn
    return decorator


def apply_transform(df: pd.DataFrame, op_config: dict[str, Any]) -> pd.DataFrame:
    """Look up and apply a registered transform op."""
    op_name = op_config["op"]
    if op_name not in _REGISTRY:
        raise KeyError(f"Unknown transform op: {op_name!r}")
    return _REGISTRY[op_name](df, **{k: v for k, v in op_config.items() if k != "op"})
