"""Airflow on_failure_callback → the agentic loop.

on_failure_agent assembles the diagnosis context and runs:
    classify → diagnose → validate → route → persist.

The whole thing is wrapped so a failure inside the agent never masks or worsens
the original task failure. LLM input (log text) is untrusted; the only
executable surface downstream is a schema-checked, dry-run-tested config patch.
"""
from __future__ import annotations

from typing import Any

from agents.classifier import classify
from agents.diagnoser import diagnose
from agents.router import route
from agents.store import (
    last_run_metrics,
    read_tenant_config,
    record_error_event,
    record_fix_proposal,
)
from agents.validator import validate_fix


def _read_log_tail(ti: Any, max_chars: int = 4000) -> str:
    """Best-effort read of the task's log tail."""
    try:
        handler = getattr(ti, "log", None)
        if handler is None:
            return ""
        # Airflow log retrieval varies by version; keep this defensive.
        return str(getattr(ti, "error", "") or "")[:max_chars]
    except Exception:
        return ""


def _auto_fix_attempt(context: dict[str, Any]) -> int:
    """Chained auto-fix count carried in dag_run.conf by router._retrigger."""
    conf = getattr(context.get("dag_run"), "conf", None) or {}
    try:
        return max(0, int(conf.get("auto_fix_attempt", 0)))
    except (TypeError, ValueError, AttributeError):
        return 0


def build_diag_ctx(context: dict[str, Any]) -> dict[str, Any]:
    """Assemble the diagnosis context from an Airflow callback context."""
    ti = context["task_instance"]
    tenant_id = ti.dag_id.removeprefix("pipeline_")
    try:
        config = read_tenant_config(tenant_id)
    except Exception:
        config = {}
    return {
        "auto_fix_attempt": _auto_fix_attempt(context),
        "tenant_id": tenant_id,
        "task_id": getattr(ti, "task_id", ""),
        "log_excerpt": _read_log_tail(ti),
        "exception": str(context.get("exception", "")),
        "config": config,
        "recent_metrics": last_run_metrics(tenant_id),
        "ds": context.get("ds", ""),
    }


def run_agent(diag_ctx: dict[str, Any]) -> dict[str, Any]:
    """Run classify→diagnose→validate→route on a prepared context.

    Returns a summary dict (category, proposal, verdict, outcome). Persists an
    error_event and a fix_proposal along the way.
    """
    category, confidence = classify(diag_ctx)
    proposal = diagnose(diag_ctx, category)
    verdict = validate_fix(proposal, diag_ctx)
    decision = route(proposal, verdict, diag_ctx)

    event_id = record_error_event(diag_ctx, category)
    record_fix_proposal(event_id, proposal, decision["outcome"])

    return {
        "category": category,
        "classifier_confidence": confidence,
        "proposal": proposal,
        "verdict": verdict,
        "outcome": decision["outcome"],
        "reason": decision.get("reason"),
        "event_id": event_id,
    }


def on_failure_agent(context: dict[str, Any]) -> None:
    """Airflow entry point. Never raises — the agent must not worsen a failure."""
    try:
        diag_ctx = build_diag_ctx(context)
        summary = run_agent(diag_ctx)
        print(
            f"[agent] tenant={diag_ctx['tenant_id']} category={summary['category']} "
            f"outcome={summary['outcome']} ({summary['reason']})"
        )
    except Exception as exc:  # noqa: BLE001
        print(f"[agent] failed to process callback: {exc!r}")
