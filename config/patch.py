"""JSON-Merge-Patch (RFC 7396) application and versioned config storage.

apply_merge_patch: used by the agentic layer (Phase 6) to apply proposed fixes.
save/list/load_version: versioning so every auto-applied patch is reversible.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def apply_merge_patch(base: dict[str, Any], patch: dict[str, Any]) -> dict[str, Any]:
    """Return a new dict with patch merged into base (RFC 7396).

    A null value in patch means 'delete this key from base'.
    """
    result = dict(base)
    for key, value in patch.items():
        if value is None:
            result.pop(key, None)
        else:
            result[key] = value
    return result


# ---------------------------------------------------------------------------
# Versioning helpers
# ---------------------------------------------------------------------------

def _versions_dir(tenant_id: str, base: Path | None = None) -> Path:
    root = base or Path("tenants")
    return root / ".versions" / tenant_id


def save_versioned_config(
    tenant_id: str,
    config: dict[str, Any],
    base: Path | None = None,
) -> Path:
    """Snapshot config to tenants/.versions/{tenant_id}/{timestamp}.json."""
    d = _versions_dir(tenant_id, base)
    d.mkdir(parents=True, exist_ok=True)
    ts = datetime.now(tz=timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    path = d / f"{ts}.json"
    path.write_text(json.dumps(config, indent=2))
    return path


def list_versions(tenant_id: str, base: Path | None = None) -> list[str]:
    """Return sorted list of version timestamps (stems) for tenant_id."""
    d = _versions_dir(tenant_id, base)
    if not d.exists():
        return []
    return sorted(p.stem for p in d.glob("*.json"))


def load_version(
    tenant_id: str, timestamp: str, base: Path | None = None
) -> dict[str, Any]:
    """Load a specific versioned config snapshot for rollback."""
    path = _versions_dir(tenant_id, base) / f"{timestamp}.json"
    return json.loads(path.read_text())
