"""JSON Schema definition and validator for tenant configs.

Validates tenant JSON files at load time so misconfiguration fails fast.
"""
from __future__ import annotations

from typing import Any

import jsonschema

TENANT_SCHEMA: dict[str, Any] = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "type": "object",
    "required": ["tenant_id", "schedule", "resources", "pipeline"],
    "properties": {
        "tenant_id": {"type": "string", "pattern": "^[a-z0-9_]+$"},
        "display_name": {"type": "string"},
        "schedule": {"type": "string"},
        "resources": {
            "type": "object",
            "required": ["pool", "pool_slots", "max_active_runs"],
            "properties": {
                "pool": {"type": "string"},
                "pool_slots": {"type": "integer", "minimum": 1},
                "max_active_runs": {"type": "integer", "minimum": 1},
                "priority_weight": {"type": "integer", "minimum": 1},
            },
        },
        "auto_fix": {
            "type": "object",
            "properties": {
                "enabled": {"type": "boolean"},
                "allowed_fix_types": {
                    "type": "array",
                    "items": {
                        "enum": ["CONFIG_PATCH", "DATA_FIX", "CODE_CHANGE", "INFRA"]
                    },
                },
                "min_confidence": {"type": "number", "minimum": 0, "maximum": 1},
                # Auto-fix loop cap (architecture §16): after this many chained
                # auto-fix re-runs, the next proposal is forced to escalate.
                "max_attempts": {"type": "integer", "minimum": 1},
            },
        },
        "pipeline": {
            "type": "object",
            "required": ["extract", "transform", "load"],
            "properties": {
                "extract": {
                    "type": "object",
                    "required": ["type"],
                    "properties": {
                        "type": {"enum": ["csv", "json", "postgres", "api", "s3"]},
                    },
                },
                "transform": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "required": ["op"],
                        "properties": {
                            "op": {
                                "enum": [
                                    "rename",
                                    "cast",
                                    "drop_nulls",
                                    "fillna",
                                    "filter",
                                    "dedupe",
                                    "derive",
                                    "map_values",
                                ]
                            }
                        },
                    },
                },
                "validate": {"type": "object"},
                "load": {
                    "type": "object",
                    "required": ["type"],
                    "properties": {
                        "type": {"enum": ["postgres", "csv", "parquet"]},
                    },
                },
            },
        },
    },
}


def validate_tenant_config(config: dict[str, Any]) -> None:
    """Raise jsonschema.ValidationError if config is invalid."""
    jsonschema.validate(instance=config, schema=TENANT_SCHEMA)


def validate_config_schema(config: dict[str, Any]) -> tuple[bool, str]:
    """Return (True, '') or (False, error_message). Used by the agent validator."""
    try:
        validate_tenant_config(config)
        return True, ""
    except jsonschema.ValidationError as exc:
        return False, exc.message
