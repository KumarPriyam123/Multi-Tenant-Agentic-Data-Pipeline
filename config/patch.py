"""JSON-Merge-Patch (RFC 7396) application and versioned patch storage.

Populated fully in Phase 6.
"""
from __future__ import annotations

from typing import Any


def apply_merge_patch(base: dict[str, Any], patch: dict[str, Any]) -> dict[str, Any]:
    """Return a new dict with patch merged into base (RFC 7396)."""
    result = dict(base)
    for key, value in patch.items():
        if value is None:
            result.pop(key, None)
        else:
            result[key] = value
    return result
