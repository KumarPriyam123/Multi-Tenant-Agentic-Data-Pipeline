"""Load-time config gate: read → JSON Schema → tenant scope → identity.

Every path that brings a tenant config into the platform (DAG factory, task
runtime, onboarding) goes through `load_tenant_config`, so a bad config fails
fast with a precise message instead of mid-run (invariant 3).

`discover_tenant_configs` validates each file independently: one tenant's
malformed JSON is reported and skipped, it never takes down other tenants'
DAGs (invariant 1 — shared failure is a bug). No Airflow imports here.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import jsonschema

from config.schema import validate_tenant_config
from config.scope import tenant_scope_violations


class TenantConfigError(ValueError):
    """A tenant config failed load-time validation."""


def load_tenant_config(path: Path | str) -> dict[str, Any]:
    """Read and fully validate one tenant file. Raises TenantConfigError."""
    path = Path(path)
    try:
        cfg = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise TenantConfigError(f"{path.name}: unreadable JSON: {exc}") from exc
    if not isinstance(cfg, dict):
        raise TenantConfigError(f"{path.name}: top level must be a JSON object")

    try:
        validate_tenant_config(cfg)
    except jsonschema.ValidationError as exc:
        loc = ".".join(str(p) for p in exc.absolute_path) or "<root>"
        raise TenantConfigError(f"{path.name}: schema invalid at {loc}: {exc.message}") from exc

    if cfg["tenant_id"] != path.stem:
        raise TenantConfigError(
            f"{path.name}: tenant_id {cfg['tenant_id']!r} must match the file name {path.stem!r}"
        )

    violations = tenant_scope_violations(cfg)
    if violations:
        raise TenantConfigError(f"{path.name}: tenant scope violated: " + "; ".join(violations))
    return cfg


def discover_tenant_configs(
    tenants_dir: Path | str,
) -> tuple[list[tuple[dict[str, Any], Path]], dict[str, str]]:
    """Validate every tenants/*.json independently.

    Returns (valid, errors): valid is [(config, path)] sorted by file name;
    errors maps file name → reason for every file that was skipped.
    """
    valid: list[tuple[dict[str, Any], Path]] = []
    errors: dict[str, str] = {}
    for path in sorted(Path(tenants_dir).glob("*.json")):
        try:
            valid.append((load_tenant_config(path), path))
        except TenantConfigError as exc:
            errors[path.name] = str(exc)
    return valid, errors
