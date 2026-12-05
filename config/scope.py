"""Tenant-scope rules: the isolation half of config validation.

JSON Schema (config/schema.py) checks a config's *shape*. This module checks
that everything a config points at belongs to *its own* tenant (invariant 1):

  • pool              → "<tenant_id>_pool"            (resource layer)
  • conn_id           → "<tenant_id>_db"              (credential layer)
  • Postgres table    → "<tenant_id>.<name>"          (data layer)
  • file paths        → "/data/<tenant_id>/..."       (storage layer)
  • no inline secrets → no conn_str in a tenant file  (invariant 4)

It also defines the *agent patch surface*: the only config fields an AI fix
proposal may touch (invariant 2). Identity, resources, auto-fix policy, schedule
and load/extract targets are human-only — a patch that names any of them is
rejected before validation even starts, so the agent can never redirect a
tenant's writes, widen its own permissions, or rename a tenant.
"""
from __future__ import annotations

import posixpath
from typing import Any

# Fields an AI config patch may change. Everything else is protected.
AGENT_PATCHABLE: tuple[tuple[str, ...], ...] = (
    ("pipeline", "transform"),
    ("pipeline", "validate"),
    ("pipeline", "extract", "options"),
)

_DATA_ROOTS = ("/data", "data")


# ---------------------------------------------------------------------------
# Load-time tenant scope
# ---------------------------------------------------------------------------

def _path_in_scope(path: str, tenant_id: str) -> bool:
    """True if `path` lives under /data/<tenant_id>/ (or data/<tenant_id>/)."""
    if ".." in path.replace("\\", "/").split("/"):
        return False
    norm = posixpath.normpath(path.replace("\\", "/"))
    return any(norm.startswith(f"{root}/{tenant_id}/") for root in _DATA_ROOTS)


def _check_table(table: Any, tenant_id: str, where: str) -> list[str]:
    if not isinstance(table, str) or "." not in table:
        return [f"{where}: table {table!r} must be schema-qualified as '{tenant_id}.<name>'"]
    schema, name = table.split(".", 1)
    if schema != tenant_id or not name or "." in name:
        return [f"{where}: table {table!r} is outside schema '{tenant_id}'"]
    return []


def tenant_scope_violations(config: dict[str, Any]) -> list[str]:
    """Return human-readable isolation violations (empty list = in scope)."""
    tid = config.get("tenant_id", "")
    out: list[str] = []

    pool = config.get("resources", {}).get("pool")
    if pool != f"{tid}_pool":
        out.append(f"resources.pool {pool!r} must be '{tid}_pool' (pools are never shared)")

    pipeline = config.get("pipeline", {})
    for stage in ("extract", "load"):
        block = pipeline.get(stage, {})
        where = f"pipeline.{stage}"
        if "conn_str" in block:
            out.append(f"{where}.conn_str: credentials must come from an Airflow "
                       f"Connection ('{tid}_db') or env, never the tenant file")
        conn_id = block.get("conn_id")
        if conn_id is not None and conn_id != f"{tid}_db":
            out.append(f"{where}.conn_id {conn_id!r} must be '{tid}_db'")
        if "path" in block and not _path_in_scope(str(block["path"]), tid):
            out.append(f"{where}.path {block['path']!r} must be under /data/{tid}/")

    extract = pipeline.get("extract", {})
    if extract.get("type") == "postgres":
        if "query" in extract:
            out.append("pipeline.extract.query: free-form SQL cannot be proven "
                       "schema-local; use 'table' instead")
        out += _check_table(extract.get("table"), tid, "pipeline.extract")

    load = pipeline.get("load", {})
    if load.get("type") == "postgres":
        out += _check_table(load.get("table"), tid, "pipeline.load")

    return out


# ---------------------------------------------------------------------------
# Agent patch surface
# ---------------------------------------------------------------------------

def agent_patch_violations(patch: dict[str, Any]) -> list[str]:
    """Return dotted paths in `patch` that fall outside AGENT_PATCHABLE."""
    out: list[str] = []

    def walk(node: dict[str, Any], prefix: tuple[str, ...]) -> None:
        for key, value in node.items():
            path = (*prefix, str(key))
            dotted = ".".join(path)
            if path in AGENT_PATCHABLE and value is None:
                out.append(f"{dotted} (may not be deleted)")
            elif any(path[: len(a)] == a for a in AGENT_PATCHABLE):
                continue  # inside an allowed subtree
            elif isinstance(value, dict) and any(a[: len(path)] == path for a in AGENT_PATCHABLE):
                walk(value, path)  # on the way to an allowed subtree
            else:
                out.append(dotted)

    walk(patch, ())
    return out
