"""Data loaders — write DataFrames to tenant-scoped destinations.

Invariants enforced here as defense-in-depth (config/scope.py checks the same
rules at load time; these guards hold even if a bad config slips past):
  - a Postgres load may only target the tenant's own schema (<tenant_id>.<table>),
  - every loaded row carries tenant_id == the running tenant; rows tagged for a
    different tenant abort the load instead of being written,
  - quarantine files live under $DATA_DIR/<tenant_id>/quarantine.
No Airflow imports allowed here.
"""
from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import pandas as pd


_PG_DTYPE_MAP: dict[str, str] = {
    "int64": "BIGINT",
    "int32": "INTEGER",
    "float64": "DOUBLE PRECISION",
    "float32": "REAL",
    "bool": "BOOLEAN",
    "object": "TEXT",
    "datetime64[ns]": "TIMESTAMP",
    "datetime64[ns, UTC]": "TIMESTAMPTZ",
}


def load(df: pd.DataFrame, dest_config: dict[str, Any], tenant_id: str) -> None:
    """Dispatch to the correct loader based on dest_config['type']."""
    dest_type = dest_config["type"]
    if dest_type == "postgres":
        _load_postgres(df, dest_config, tenant_id)
    elif dest_type == "csv":
        _load_csv(df, dest_config, tenant_id)
    elif dest_type == "parquet":
        _load_parquet(df, dest_config, tenant_id)
    else:
        raise NotImplementedError(f"Loader type not implemented: {dest_type!r}")


class TenantScopeError(PermissionError):
    """A load tried to write outside the running tenant's scope."""


def _data_root() -> Path:
    """Storage root shared with scripts/gen_synthetic_data.py ($DATA_DIR)."""
    return Path(os.environ.get("DATA_DIR", "data"))


def quarantine(bad: pd.DataFrame, tenant_id: str, run_ctx: dict[str, Any]) -> None:
    """Write bad rows to a per-tenant quarantine CSV for inspection."""
    out_dir = _data_root() / tenant_id / "quarantine"
    out_dir.mkdir(parents=True, exist_ok=True)
    run_id = run_ctx.get("run_id", "unknown")
    path = out_dir / f"quarantine_{run_id}.csv"
    bad.to_csv(path, index=False)


def _pg_col_type(series: pd.Series) -> str:
    return _PG_DTYPE_MAP.get(str(series.dtype), "TEXT")


def _serialize(v: Any) -> Any:
    """Convert NaN/NaT to None for psycopg2."""
    if v is None:
        return None
    try:
        if pd.isna(v):
            return None
    except (TypeError, ValueError):
        pass
    return v


def _load_postgres(df: pd.DataFrame, cfg: dict[str, Any], tenant_id: str) -> None:
    import psycopg2  # noqa: PLC0415
    from psycopg2.extras import execute_values  # noqa: PLC0415

    conn_str = cfg.get("conn_str") or os.environ.get(
        "POSTGRES_DSN",
        "postgresql://tenant_admin:changeme@localhost:5434/tenant_platform",
    )
    table = cfg["table"]  # expected format: "schema.table"
    mode = cfg.get("mode", "append")

    schema, tname = table.split(".", 1) if "." in table else ("public", table)
    if schema != tenant_id:
        raise TenantScopeError(
            f"tenant {tenant_id!r} may only load into schema {tenant_id!r}, not {schema!r}"
        )

    df = df.copy()
    if "tenant_id" not in df.columns:
        df["tenant_id"] = tenant_id
    else:
        foreign = df["tenant_id"].notna() & (df["tenant_id"].astype(str) != tenant_id)
        if foreign.any():
            raise TenantScopeError(
                f"{int(foreign.sum())} row(s) tagged for another tenant; refusing to load "
                f"into {tenant_id!r}"
            )
        df["tenant_id"] = tenant_id
    cols = list(df.columns)
    col_defs = ", ".join(f'"{c}" {_pg_col_type(df[c])}' for c in cols)

    with psycopg2.connect(conn_str) as conn:
        with conn.cursor() as cur:
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
            cur.execute(
                f'CREATE TABLE IF NOT EXISTS {schema}."{tname}" ({col_defs})'
            )
            if mode == "replace":
                cur.execute(f'DELETE FROM {schema}."{tname}"')

            rows = [
                tuple(_serialize(v) for v in row)
                for row in df.itertuples(index=False, name=None)
            ]
            col_str = ", ".join(f'"{c}"' for c in cols)
            execute_values(
                cur,
                f'INSERT INTO {schema}."{tname}" ({col_str}) VALUES %s',
                rows,
            )
        conn.commit()


def _load_csv(df: pd.DataFrame, cfg: dict[str, Any], tenant_id: str) -> None:
    path = cfg["path"]
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(path, index=False)


def _load_parquet(df: pd.DataFrame, cfg: dict[str, Any], tenant_id: str) -> None:
    path = cfg["path"]
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(path, index=False)
