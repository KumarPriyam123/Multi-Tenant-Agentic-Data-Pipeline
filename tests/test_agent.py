"""Phase 6 acceptance — the agentic diagnose→validate→route loop.

Safety-focused:
  - only a CONFIG_PATCH that passes schema + sandbox dry-run is `validated`,
  - auto-apply requires the full invariant-#2 conjunction; else escalate,
  - a broken run yields a persisted, validated fix_proposal,
  - nothing outside agents/llm.py imports openai/groq.

LLM calls are monkeypatched (never hit a real provider). DB-backed persistence
tests skip when Postgres is unreachable.
"""
from __future__ import annotations

import json
import os
import re
from pathlib import Path

import pytest

from agents import diagnoser, router, validator
from config.patch import apply_merge_patch

POSTGRES_DSN = os.environ.get(
    "POSTGRES_DSN", "postgresql://tenant_admin:changeme@localhost:5434/tenant_platform"
)


def _postgres_available() -> bool:
    try:
        import psycopg2  # noqa: PLC0415

        psycopg2.connect(POSTGRES_DSN, connect_timeout=2).close()
        return True
    except Exception:
        return False


requires_postgres = pytest.mark.skipif(
    not _postgres_available(), reason="Postgres not reachable — run docker-compose up -d"
)

_REPO = Path(__file__).parent.parent


# ---------------------------------------------------------------------------
# Fixtures: a config that fails on cast('N/A') and the patch that fixes it
# ---------------------------------------------------------------------------

def _base_cfg() -> dict:
    return {
        "tenant_id": "tenant_x",
        "display_name": "Test Co",
        "schedule": "@daily",
        "resources": {"pool": "p", "pool_slots": 1, "max_active_runs": 1},
        "auto_fix": {"enabled": True, "allowed_fix_types": ["CONFIG_PATCH"], "min_confidence": 0.85},
        "pipeline": {
            "extract": {"type": "csv", "path": "/nope/{{ ds }}.csv"},
            "transform": [{"op": "cast", "columns": {"age": "float"}}],
            "load": {"type": "postgres", "table": "tenant_x.records", "conn_str": POSTGRES_DSN},
        },
    }


_FIX_PATCH = {
    "pipeline": {
        "transform": [
            {"op": "map_values", "column": "age", "map": {"N/A": None}},
            {"op": "cast", "columns": {"age": "float"}},
        ]
    }
}


@pytest.fixture()
def sample_csv(tmp_path: Path) -> Path:
    p = tmp_path / "sample.csv"
    p.write_text("age\n25\nN/A\n30\n")
    return p


def _ctx(sample_csv: Path, cfg: dict | None = None) -> dict:
    return {
        "tenant_id": "tenant_x",
        "config": cfg or _base_cfg(),
        "sample_path": str(sample_csv),
        "no_retrigger": True,
    }


# ---------------------------------------------------------------------------
# Recursive merge patch (nested config)
# ---------------------------------------------------------------------------

def test_merge_patch_is_recursive() -> None:
    base = {"pipeline": {"load": {"type": "postgres"}, "transform": [1]}}
    patch = {"pipeline": {"transform": [2, 3]}}
    out = apply_merge_patch(base, patch)
    assert out["pipeline"]["load"] == {"type": "postgres"}  # untouched
    assert out["pipeline"]["transform"] == [2, 3]           # replaced


def test_merge_patch_null_deletes() -> None:
    assert apply_merge_patch({"a": 1, "b": 2}, {"b": None}) == {"a": 1}


# ---------------------------------------------------------------------------
# Validator: eligibility + schema + dry-run
# ---------------------------------------------------------------------------

def test_validate_accepts_good_config_patch(sample_csv: Path) -> None:
    proposal = {"fix_type": "CONFIG_PATCH", "config_patch": _FIX_PATCH, "confidence": 0.95}
    verdict = validator.validate_fix(proposal, _ctx(sample_csv))
    assert verdict["validated"] is True
    assert "candidate_config" in verdict


def test_validate_rejects_non_config_patch(sample_csv: Path) -> None:
    proposal = {"fix_type": "DATA_FIX", "config_patch": None, "confidence": 0.95}
    verdict = validator.validate_fix(proposal, _ctx(sample_csv))
    assert verdict["validated"] is False


def test_validate_rejects_patch_that_breaks_dry_run(sample_csv: Path) -> None:
    # Patch that still casts 'N/A' → dry-run raises → rejected
    bad_patch = {"pipeline": {"transform": [{"op": "cast", "columns": {"age": "int"}}]}}
    proposal = {"fix_type": "CONFIG_PATCH", "config_patch": bad_patch, "confidence": 0.99}
    verdict = validator.validate_fix(proposal, _ctx(sample_csv))
    assert verdict["validated"] is False
    assert "dry-run" in verdict["reason"]


def test_validate_rejects_schema_invalid_patch(sample_csv: Path) -> None:
    bad_patch = {"pipeline": {"transform": [{"op": "no_such_op"}]}}
    proposal = {"fix_type": "CONFIG_PATCH", "config_patch": bad_patch, "confidence": 0.99}
    verdict = validator.validate_fix(proposal, _ctx(sample_csv))
    assert verdict["validated"] is False
    assert "schema" in verdict["reason"]


@pytest.mark.parametrize("patch", [
    {"tenant_id": "tenant_b"},                                           # rename the tenant
    {"auto_fix": {"min_confidence": 0.0}},                               # widen own permissions
    {"pipeline": {"load": {"table": "tenant_b.records"}}},               # cross-tenant write
    {"pipeline": {"extract": {"path": "/data/tenant_b/input/x.csv"}}},   # cross-tenant read
    {"resources": {"pool": "tenant_b_pool"}},                            # steal another pool
])
def test_validate_rejects_patch_outside_agent_surface(sample_csv: Path, patch: dict) -> None:
    """Even a schema-valid, dry-run-clean patch is refused if it names a protected field."""
    candidate = apply_merge_patch(_base_cfg(), patch)
    assert validator.validate_config_schema(candidate)[0]  # would pass the schema alone
    proposal = {"fix_type": "CONFIG_PATCH", "config_patch": patch, "confidence": 0.99}
    verdict = validator.validate_fix(proposal, _ctx(sample_csv))
    assert verdict["validated"] is False
    assert "protected field" in verdict["reason"]


# ---------------------------------------------------------------------------
# Diagnoser: defensive JSON parsing, never eval
# ---------------------------------------------------------------------------

def test_diagnose_parses_fenced_json(monkeypatch: pytest.MonkeyPatch) -> None:
    canned = "```json\n" + json.dumps({
        "root_cause": "age has 'N/A'", "fix": "map N/A to null",
        "fix_type": "CONFIG_PATCH", "config_patch": _FIX_PATCH, "confidence": 0.91,
    }) + "\n```"
    monkeypatch.setattr(diagnoser, "chat", lambda system, user, temperature=0.2: canned)
    out = diagnoser.diagnose({"config": _base_cfg()}, "data_quality")
    assert out["fix_type"] == "CONFIG_PATCH"
    assert out["confidence"] == 0.91
    assert out["config_patch"] == _FIX_PATCH


def test_diagnose_handles_garbage(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(diagnoser, "chat", lambda system, user, temperature=0.2: "not json at all")
    out = diagnoser.diagnose({"config": _base_cfg()}, "data_quality")
    assert out["fix_type"] == "UNKNOWN"
    assert out["confidence"] == 0.0
    assert out["config_patch"] is None


# ---------------------------------------------------------------------------
# Router: the auto-apply conjunction
# ---------------------------------------------------------------------------

def _router_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    """Point the tenants dir at a temp copy so router never mutates real files."""
    tenants = tmp_path / "tenants"
    tenants.mkdir()
    (tenants / "tenant_x.json").write_text(json.dumps(_base_cfg(), indent=2))
    monkeypatch.setenv("TENANTS_DIR", str(tenants))
    return tenants


def test_route_auto_applies_and_versions(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, sample_csv: Path) -> None:
    tenants = _router_env(monkeypatch, tmp_path)
    proposal = {"fix_type": "CONFIG_PATCH", "config_patch": _FIX_PATCH, "confidence": 0.95}
    candidate = apply_merge_patch(_base_cfg(), _FIX_PATCH)
    verdict = {"validated": True, "candidate_config": candidate}

    decision = router.route(proposal, verdict, _ctx(sample_csv))
    assert decision["outcome"] == "auto_applied"

    # new config written + a version snapshot exists (reversible)
    written = json.loads((tenants / "tenant_x.json").read_text())
    assert written["pipeline"]["transform"][0]["op"] == "map_values"
    versions = list((tenants / ".versions" / "tenant_x").glob("*.json"))
    assert len(versions) == 1


@pytest.mark.parametrize("proposal", [
    {"fix_type": "DATA_FIX", "config_patch": None, "confidence": 0.99},                # not a config patch
    {"fix_type": "CONFIG_PATCH", "config_patch": _FIX_PATCH, "confidence": 0.50},       # below floor
])
def test_route_escalates(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, sample_csv: Path, proposal: dict) -> None:
    _router_env(monkeypatch, tmp_path)
    candidate = apply_merge_patch(_base_cfg(), _FIX_PATCH)
    verdict = {"validated": True, "candidate_config": candidate}
    decision = router.route(proposal, verdict, _ctx(sample_csv))
    assert decision["outcome"] == "escalated"


def test_route_escalates_when_validation_failed(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, sample_csv: Path) -> None:
    _router_env(monkeypatch, tmp_path)
    proposal = {"fix_type": "CONFIG_PATCH", "config_patch": _FIX_PATCH, "confidence": 0.99}
    verdict = {"validated": False, "reason": "dry-run failed: boom"}
    decision = router.route(proposal, verdict, _ctx(sample_csv))
    assert decision["outcome"] == "escalated"


# ---------------------------------------------------------------------------
# Router: auto-fix loop cap (architecture §16)
# ---------------------------------------------------------------------------

def test_route_loop_cap_forces_escalation(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, sample_csv: Path) -> None:
    tenants = _router_env(monkeypatch, tmp_path)
    proposal = {"fix_type": "CONFIG_PATCH", "config_patch": _FIX_PATCH, "confidence": 0.99}
    verdict = {"validated": True, "candidate_config": apply_merge_patch(_base_cfg(), _FIX_PATCH)}

    # Default cap is 3: chained attempts 0,1,2 may auto-apply, the 3rd chained failure escalates.
    for attempt in range(router.DEFAULT_MAX_ATTEMPTS):
        ctx = {**_ctx(sample_csv), "auto_fix_attempt": attempt}
        decision = router.route(proposal, verdict, ctx)
        assert decision["outcome"] == "auto_applied"
        assert decision["auto_fix_attempt"] == attempt + 1

    ctx = {**_ctx(sample_csv), "auto_fix_attempt": router.DEFAULT_MAX_ATTEMPTS}
    decision = router.route(proposal, verdict, ctx)
    assert decision["outcome"] == "escalated"
    assert "loop cap" in decision["reason"]
    assert len(list((tenants / ".versions" / "tenant_x").glob("*.json"))) >= 1


def test_route_loop_cap_respects_tenant_max_attempts(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, sample_csv: Path) -> None:
    _router_env(monkeypatch, tmp_path)
    cfg = _base_cfg()
    cfg["auto_fix"]["max_attempts"] = 1
    proposal = {"fix_type": "CONFIG_PATCH", "config_patch": _FIX_PATCH, "confidence": 0.99}
    verdict = {"validated": True, "candidate_config": apply_merge_patch(cfg, _FIX_PATCH)}
    assert router.route(proposal, verdict, {**_ctx(sample_csv, cfg), "auto_fix_attempt": 0})["outcome"] == "auto_applied"
    assert router.route(proposal, verdict, {**_ctx(sample_csv, cfg), "auto_fix_attempt": 1})["outcome"] == "escalated"


def test_retrigger_carries_attempt_in_dag_run_conf(monkeypatch: pytest.MonkeyPatch) -> None:
    import requests

    sent: dict = {}
    monkeypatch.setattr(requests, "post", lambda url, json=None, **kw: sent.update(url=url, body=json))
    router._retrigger("tenant_x", {}, 2)
    assert sent["url"].endswith("/dags/pipeline_tenant_x/dagRuns")
    assert sent["body"]["conf"] == {"triggered_by": "agent_auto_fix", "auto_fix_attempt": 2}


def test_callback_reads_attempt_from_dag_run_conf() -> None:
    from types import SimpleNamespace

    from agents import callbacks

    assert callbacks._auto_fix_attempt({"dag_run": SimpleNamespace(conf={"auto_fix_attempt": 2})}) == 2
    assert callbacks._auto_fix_attempt({"dag_run": SimpleNamespace(conf=None)}) == 0  # scheduled run
    assert callbacks._auto_fix_attempt({}) == 0
    assert callbacks._auto_fix_attempt({"dag_run": SimpleNamespace(conf={"auto_fix_attempt": "x"})}) == 0


# ---------------------------------------------------------------------------
# End-to-end: broken run → persisted, validated, auto-applied fix_proposal
# ---------------------------------------------------------------------------

@requires_postgres
def test_broken_run_persists_validated_fix_proposal(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, sample_csv: Path
) -> None:
    import psycopg2  # noqa: PLC0415

    from agents import callbacks

    _router_env(monkeypatch, tmp_path)
    canned = json.dumps({
        "root_cause": "age column contains 'N/A'", "fix": "map N/A to null before cast",
        "fix_type": "CONFIG_PATCH", "config_patch": _FIX_PATCH, "confidence": 0.93,
    })
    monkeypatch.setattr(diagnoser, "chat", lambda system, user, temperature=0.2: canned)

    diag_ctx = {
        "tenant_id": "tenant_x",
        "config": _base_cfg(),
        "sample_path": str(sample_csv),
        "exception": "ValueError: could not convert string to float: 'N/A'",
        "log_excerpt": "cast(age) failed",
        "no_retrigger": True,
    }
    summary = callbacks.run_agent(diag_ctx)

    assert summary["verdict"]["validated"] is True
    assert summary["outcome"] == "auto_applied"
    assert summary["event_id"] is not None

    with psycopg2.connect(POSTGRES_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT fix_type, outcome, config_patch FROM meta.fix_proposals WHERE event_id = %s",
                (summary["event_id"],),
            )
            row = cur.fetchone()
    assert row is not None, "no fix_proposal persisted"
    assert row[0] == "CONFIG_PATCH"
    assert row[1] == "auto_applied"
    assert row[2] is not None  # config_patch stored as JSONB


@requires_postgres
def test_data_fix_escalates_and_persists(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    import psycopg2  # noqa: PLC0415

    from agents import callbacks

    _router_env(monkeypatch, tmp_path)
    canned = json.dumps({
        "root_cause": "source file corrupt", "fix": "re-request the file",
        "fix_type": "DATA_FIX", "config_patch": None, "confidence": 0.99,
    })
    monkeypatch.setattr(diagnoser, "chat", lambda system, user, temperature=0.2: canned)

    diag_ctx = {"tenant_id": "tenant_x", "config": _base_cfg(),
                "exception": "corrupt", "log_excerpt": "", "no_retrigger": True}
    summary = callbacks.run_agent(diag_ctx)
    assert summary["outcome"] == "escalated"

    with psycopg2.connect(POSTGRES_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT outcome FROM meta.fix_proposals WHERE event_id = %s",
                (summary["event_id"],),
            )
            assert cur.fetchone()[0] == "escalated"


# ---------------------------------------------------------------------------
# Guard: only agents/llm.py may import openai/groq
# ---------------------------------------------------------------------------

def test_only_llm_module_imports_providers() -> None:
    pattern = re.compile(r"^\s*(?:from|import)\s+(?:openai|groq)\b", re.MULTILINE)
    offenders = []
    for sub in ("agents", "etl_engine", "config", "dags", "ml", "scripts"):
        for py in (_REPO / sub).rglob("*.py"):
            if py.name == "llm.py":
                continue
            if pattern.search(py.read_text(encoding="utf-8")):
                offenders.append(str(py.relative_to(_REPO)))
    assert not offenders, f"provider SDK imported outside agents/llm.py: {offenders}"
