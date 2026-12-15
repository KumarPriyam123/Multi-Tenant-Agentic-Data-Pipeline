"""Transform-op registry.

Register a new operation with @op("name"). Never add if/elif dispatch chains.
"""
from __future__ import annotations

from numbers import Real
from typing import Any, Callable

import pandas as pd

_REGISTRY: dict[str, Callable] = {}


def op(name: str) -> Callable:
    """Decorator that registers a transform operation by name."""
    def decorator(fn: Callable) -> Callable:
        _REGISTRY[name] = fn
        return fn
    return decorator


def apply(df: pd.DataFrame, step: dict[str, Any]) -> pd.DataFrame:
    """Look up and apply a registered transform op."""
    op_name = step["op"]
    if op_name not in _REGISTRY:
        raise ValueError(f"Unknown transform op: {op_name!r}")
    return _REGISTRY[op_name](df, step)


# Alias kept for backward compatibility with Phase 0 smoke test.
apply_transform = apply


@op("rename")
def _rename(df: pd.DataFrame, step: dict[str, Any]) -> pd.DataFrame:
    return df.rename(columns=step["map"])


_TEXT_BOOLEANS = {"true": True, "1": True, "false": False, "0": False}


def _parse_flag(value: Any, column: str) -> Any:
    if isinstance(value, Real) and value in (0, 1):
        return bool(value)
    if not isinstance(value, str):
        return value
    key = value.strip().lower()
    if key not in _TEXT_BOOLEANS:
        raise ValueError(f"Expected true, false, 1 or 0 in column {column!r}")
    return _TEXT_BOOLEANS[key]


@op("cast")
def _cast(df: pd.DataFrame, step: dict[str, Any]) -> pd.DataFrame:
    df = df.copy()
    for col, dtype in step["columns"].items():
        values = df[col]
        # astype(bool) treats every nonempty string, including "false", as true.
        if dtype in ("bool", "boolean") and pd.api.types.is_string_dtype(values.dtype):
            values = values.map(lambda value: _parse_flag(value, col))
        df[col] = values.astype(dtype)
    return df


@op("drop_nulls")
def _drop_nulls(df: pd.DataFrame, step: dict[str, Any]) -> pd.DataFrame:
    return df.dropna(subset=step["columns"])


@op("fillna")
def _fillna(df: pd.DataFrame, step: dict[str, Any]) -> pd.DataFrame:
    return df.fillna(value=step["values"])


@op("filter")
def _filter(df: pd.DataFrame, step: dict[str, Any]) -> pd.DataFrame:
    return df.query(step["expr"])


@op("dedupe")
def _dedupe(df: pd.DataFrame, step: dict[str, Any]) -> pd.DataFrame:
    return df.drop_duplicates(subset=step["keys"])


@op("derive")
def _derive(df: pd.DataFrame, step: dict[str, Any]) -> pd.DataFrame:
    df = df.copy()
    df[step["column"]] = df.eval(step["expr"])
    return df


@op("map_values")
def _map_values(df: pd.DataFrame, step: dict[str, Any]) -> pd.DataFrame:
    df = df.copy()
    df[step["column"]] = df[step["column"]].replace(step["map"])
    return df
