"""JSON Schema definition and validator for tenant configs.

Validates tenant JSON files at load time so misconfiguration fails fast.
Populated fully in Phase 1.
"""
from __future__ import annotations

from typing import Any

import jsonschema

TENANT_SCHEMA: dict[str, Any] = {
    "$schema": "http://json-schema.org/draft-07/schema#",
    "type": "object",
    "required": ["tenant_id"],
    "properties": {
        "tenant_id": {"type": "string"},
    },
    "additionalProperties": True,
}


def validate_tenant_config(config: dict[str, Any]) -> None:
    """Raise jsonschema.ValidationError if config is invalid."""
    jsonschema.validate(instance=config, schema=TENANT_SCHEMA)
