"""Data extractors keyed by source type.

Each extractor receives a source config + run context and returns a DataFrame.
No Airflow imports allowed here.
"""
from __future__ import annotations

import os
from typing import Any

import pandas as pd


def extract(source_config: dict[str, Any], run_ctx: dict[str, Any] | None = None) -> pd.DataFrame:
    """Dispatch to the correct extractor based on source_config['type']."""
    run_ctx = run_ctx or {}
    src_type = source_config["type"]

    if src_type == "csv":
        return _extract_csv(source_config, run_ctx)
    if src_type == "json":
        return _extract_json(source_config, run_ctx)
    if src_type == "postgres":
        return _extract_postgres(source_config, run_ctx)
    raise NotImplementedError(f"Extractor type not implemented: {src_type!r}")


def _render(template: str, ctx: dict[str, Any]) -> str:
    """Replace {{ key }} Jinja-style placeholders with values from ctx."""
    for key, val in ctx.items():
        template = template.replace(f"{{{{ {key} }}}}", str(val))
    return template


def _extract_csv(cfg: dict[str, Any], run_ctx: dict[str, Any]) -> pd.DataFrame:
    path = _render(cfg["path"], run_ctx)
    opts = cfg.get("options", {})
    return pd.read_csv(path, **opts)


def _extract_json(cfg: dict[str, Any], run_ctx: dict[str, Any]) -> pd.DataFrame:
    path = _render(cfg["path"], run_ctx)
    opts = cfg.get("options", {})
    return pd.read_json(path, **opts)


def _extract_postgres(cfg: dict[str, Any], run_ctx: dict[str, Any]) -> pd.DataFrame:
    import psycopg2  # noqa: PLC0415

    conn_str = cfg.get("conn_str") or os.environ.get(
        "POSTGRES_DSN",
        "postgresql://tenant_admin:changeme@localhost:5434/tenant_platform",
    )
    if "table" in cfg:
        # Preferred form: a single schema-qualified table, quoted as identifiers
        # so it can be checked for tenant scope (config/scope.py) and never
        # smuggle SQL.
        from psycopg2 import sql  # noqa: PLC0415

        schema, name = cfg["table"].split(".", 1)
        stmt = sql.SQL("SELECT * FROM {}.{}").format(sql.Identifier(schema), sql.Identifier(name))
        with psycopg2.connect(conn_str) as conn:
            return pd.read_sql_query(stmt.as_string(conn), conn)

    query = _render(cfg["query"], run_ctx)
    with psycopg2.connect(conn_str) as conn:
        return pd.read_sql_query(query, conn)
