"""Route a validated proposal: auto-apply (narrow allowlist) or escalate.

Auto-apply requires the FULL conjunction from CLAUDE.md invariant #2. If any
clause fails, the proposal is escalated to the human queue (a fix_proposals row
with outcome='escalated', written by the caller). Auto-applied patches are
versioned first (reversible) and the run is re-triggered — the failed task is
never silently mutated.

Loop cap (architecture §16): each agent re-trigger carries
dag_run.conf["auto_fix_attempt"] = n + 1. Once a run that is itself the n-th
chained auto-fix fails with n >= auto_fix.max_attempts (default 3), the next
proposal escalates no matter how confident it is, so a bad fix can never spin
an endless fix → fail → fix loop.
"""
from __future__ import annotations

import json
from typing import Any

from agents import store
from config.patch import save_versioned_config

AUTO_APPLIED = "auto_applied"
ESCALATED = "escalated"
DEFAULT_MAX_ATTEMPTS = 3


def _attempt(ctx: dict[str, Any]) -> int:
    """How many chained auto-fixes led to the run that just failed."""
    try:
        return max(0, int(ctx.get("auto_fix_attempt", 0)))
    except (TypeError, ValueError):
        return 0


def _max_attempts(auto_fix: dict[str, Any]) -> int:
    return int(auto_fix.get("max_attempts", DEFAULT_MAX_ATTEMPTS))


def _should_auto_apply(
    proposal: dict[str, Any], verdict: dict[str, Any], auto_fix: dict[str, Any], attempt: int = 0
) -> bool:
    """The conjunction — ALL must hold (plus the §16 loop cap)."""
    return bool(
        proposal.get("fix_type") == "CONFIG_PATCH"
        and verdict.get("validated") is True
        and auto_fix.get("enabled") is True
        and "CONFIG_PATCH" in auto_fix.get("allowed_fix_types", [])
        and float(proposal.get("confidence", 0.0)) >= float(auto_fix.get("min_confidence", 1.0))
        and attempt < _max_attempts(auto_fix)
    )


def route(proposal: dict[str, Any], verdict: dict[str, Any], ctx: dict[str, Any]) -> dict[str, Any]:
    """Decide and act. Returns {outcome, reason, version_path?}."""
    tenant_id = ctx.get("tenant_id", "unknown")
    config = ctx.get("config", {})
    auto_fix = config.get("auto_fix", {})
    attempt = _attempt(ctx)

    if not _should_auto_apply(proposal, verdict, auto_fix, attempt):
        return {"outcome": ESCALATED,
                "reason": _escalation_reason(proposal, verdict, auto_fix, attempt)}

    candidate = verdict.get("candidate_config")
    if not isinstance(candidate, dict):
        return {"outcome": ESCALATED, "reason": "no candidate_config from validator"}

    tenants_dir = store._tenants_dir()
    # 1. Snapshot current config BEFORE mutating (reversible)
    version_path = save_versioned_config(tenant_id, config, base=tenants_dir)
    # 2. Write the new config through the same file the human path uses
    (tenants_dir / f"{tenant_id}.json").write_text(json.dumps(candidate, indent=2))
    # 3. Re-trigger the run (best-effort; never mutate the failed task in place)
    _retrigger(tenant_id, ctx, attempt + 1)

    return {"outcome": AUTO_APPLIED, "reason": "config patch applied + re-triggered",
            "version_path": str(version_path), "auto_fix_attempt": attempt + 1}


def _escalation_reason(
    proposal: dict[str, Any], verdict: dict[str, Any], auto_fix: dict[str, Any], attempt: int = 0
) -> str:
    if proposal.get("fix_type") != "CONFIG_PATCH":
        return f"fix_type={proposal.get('fix_type')} not auto-applicable"
    if verdict.get("validated") is not True:
        return f"validation failed: {verdict.get('reason')}"
    if auto_fix.get("enabled") is not True:
        return "tenant auto_fix disabled"
    if "CONFIG_PATCH" not in auto_fix.get("allowed_fix_types", []):
        return "CONFIG_PATCH not in tenant allowed_fix_types"
    if attempt >= _max_attempts(auto_fix):
        return (f"auto-fix loop cap reached: {attempt} chained auto-fix run(s) "
                f"already failed (max_attempts={_max_attempts(auto_fix)})")
    return (f"confidence {proposal.get('confidence')} < "
            f"min_confidence {auto_fix.get('min_confidence')}")


def _retrigger(tenant_id: str, ctx: dict[str, Any], attempt: int) -> None:
    """Best-effort DAG re-trigger. Skipped in tests / when Airflow is absent."""
    if ctx.get("no_retrigger"):
        return
    try:  # pragma: no cover - requires a live Airflow API
        import os  # noqa: PLC0415

        import requests  # noqa: PLC0415

        api = os.environ.get("AIRFLOW_API_URL", "http://localhost:8080/api/v1")
        auth = (os.environ.get("AIRFLOW_API_USER", "admin"),
                os.environ.get("AIRFLOW_API_PASS", "admin"))
        requests.post(
            f"{api}/dags/pipeline_{tenant_id}/dagRuns",
            json={"conf": {"triggered_by": "agent_auto_fix", "auto_fix_attempt": attempt}},
            auth=auth, timeout=5,
        )
    except Exception:
        pass
