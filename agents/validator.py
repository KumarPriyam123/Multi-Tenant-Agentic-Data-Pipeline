"""Safety gate: validate a proposed fix before it can affect production.

A proposal is eligible ONLY if it is a CONFIG_PATCH carrying a non-null patch.
The candidate config (base + patch) must then pass BOTH:
  1. JSON-Schema validation (the same gate a human change goes through), and
  2. a sandbox dry-run on a small data sample.

No proposal reaches the router as `validated` without clearing both. Everything
else returns validated=False with a reason and is escalated.
"""
from __future__ import annotations

from typing import Any

from agents.sandbox import dry_run, sample_input
from config.patch import apply_merge_patch
from config.schema import validate_config_schema


def validate_fix(proposal: dict[str, Any], ctx: dict[str, Any]) -> dict[str, Any]:
    """Return {validated: bool, reason: str, candidate_config?: dict}."""
    if proposal.get("fix_type") != "CONFIG_PATCH":
        return {"validated": False, "reason": "not a CONFIG_PATCH (not auto-applicable)"}

    patch = proposal.get("config_patch")
    if not isinstance(patch, dict) or not patch:
        return {"validated": False, "reason": "missing or empty config_patch"}

    base = ctx.get("config")
    if not isinstance(base, dict):
        return {"validated": False, "reason": "no base config in context"}

    # 1. Build candidate + JSON-Schema check
    candidate = apply_merge_patch(base, patch)
    ok, err = validate_config_schema(candidate)
    if not ok:
        return {"validated": False, "reason": f"schema invalid: {err}"}

    # 2. Sandbox dry-run on a small sample (side-effect-free)
    try:
        sample = sample_input(ctx)
        dry_run(candidate, sample)
    except Exception as exc:  # noqa: BLE001 — any failure = unsafe patch
        return {"validated": False, "reason": f"dry-run failed: {exc}"}

    return {"validated": True, "reason": "schema + dry-run passed", "candidate_config": candidate}
