"""Tenant-scope + agent-patch-surface rules (invariants 1, 2, 3, 4).

  - every shipped tenant config passes the full load-time gate,
  - configs pointing at another tenant's pool / connection / schema / storage,
    or carrying inline credentials, are rejected at load time,
  - one broken tenant file is skipped by discovery without hiding the others,
  - an AI patch may only touch pipeline.transform / .validate / .extract.options,
  - the Postgres loader refuses cross-schema writes and foreign tenant_id rows.

No database needed: every guard fires before a connection is opened.
"""
from __future__ import annotations

import copy
import json
import shutil
from pathlib import Path

import pandas as pd
import pytest

from config.loader import TenantConfigError, discover_tenant_configs, load_tenant_config
from config.scope import agent_patch_violations, tenant_scope_violations
from etl_engine.loaders import TenantScopeError, load

_TENANTS = Path(__file__).parent.parent / "tenants"


def _cfg(tid: str = "tenant_q") -> dict:
    return {
        "tenant_id": tid,
        "schedule": "@daily",
        "resources": {"pool": f"{tid}_pool", "pool_slots": 1, "max_active_runs": 1},
        "pipeline": {
            "extract": {"type": "csv", "path": f"/data/{tid}/input/{{{{ ds }}}}.csv"},
            "transform": [],
            "load": {"type": "postgres", "conn_id": f"{tid}_db", "table": f"{tid}.records"},
        },
    }


# ---------------------------------------------------------------------------
# Load-time tenant scope
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("tid", ["tenant_a", "tenant_b", "tenant_c"])
def test_shipped_tenants_pass_load_time_gate(tid: str) -> None:
    cfg = load_tenant_config(_TENANTS / f"{tid}.json")
    assert cfg["tenant_id"] == tid


def test_in_scope_config_has_no_violations() -> None:
    assert tenant_scope_violations(_cfg()) == []


def _mutate(path: tuple[str, ...], value: object) -> dict:
    cfg = copy.deepcopy(_cfg())
    node = cfg
    for key in path[:-1]:
        node = node[key]
    node[path[-1]] = value
    return cfg


@pytest.mark.parametrize(("path", "value", "needle"), [
    (("resources", "pool"), "shared_pool", "resources.pool"),
    (("resources", "pool"), "tenant_b_pool", "resources.pool"),
    (("pipeline", "load", "conn_id"), "tenant_b_db", "conn_id"),
    (("pipeline", "load", "table"), "tenant_b.records", "outside schema"),
    (("pipeline", "load", "table"), "records", "schema-qualified"),
    (("pipeline", "load", "table"), "meta.pipeline_runs", "outside schema"),
    (("pipeline", "load", "conn_str"), "postgresql://u:p@h/db", "conn_str"),
    (("pipeline", "extract", "path"), "/data/tenant_b/input/x.csv", "extract.path"),
    (("pipeline", "extract", "path"), "/data/tenant_q/../tenant_b/x.csv", "extract.path"),
    (("pipeline", "extract", "path"), "/etc/passwd", "extract.path"),
])
def test_out_of_scope_config_rejected(path: tuple[str, ...], value: object, needle: str) -> None:
    violations = tenant_scope_violations(_mutate(path, value))
    assert violations and any(needle in v for v in violations), violations


def test_postgres_extract_requires_tenant_table() -> None:
    cfg = _cfg()
    cfg["pipeline"]["extract"] = {"type": "postgres", "query": "SELECT * FROM tenant_b.records"}
    assert any("free-form SQL" in v for v in tenant_scope_violations(cfg))
    cfg["pipeline"]["extract"] = {"type": "postgres", "table": "tenant_b.records"}
    assert any("outside schema" in v for v in tenant_scope_violations(cfg))
    cfg["pipeline"]["extract"] = {"type": "postgres", "table": "tenant_q.source"}
    assert tenant_scope_violations(cfg) == []


def test_tenant_id_must_match_file_name(tmp_path: Path) -> None:
    (tmp_path / "tenant_q.json").write_text(json.dumps(_cfg("tenant_z")))
    with pytest.raises(TenantConfigError, match="must match the file name"):
        load_tenant_config(tmp_path / "tenant_q.json")


def test_discovery_skips_broken_tenant_but_keeps_others(tmp_path: Path) -> None:
    """One tenant's bad file must not take down every other tenant's DAG."""
    for tid in ("tenant_a", "tenant_b", "tenant_c"):
        shutil.copy(_TENANTS / f"{tid}.json", tmp_path / f"{tid}.json")
    (tmp_path / "tenant_bad.json").write_text("{ not json")
    hijack = _cfg("tenant_evil")
    hijack["pipeline"]["load"]["table"] = "tenant_a.records"
    (tmp_path / "tenant_evil.json").write_text(json.dumps(hijack))

    valid, errors = discover_tenant_configs(tmp_path)

    assert sorted(c["tenant_id"] for c, _ in valid) == ["tenant_a", "tenant_b", "tenant_c"]
    assert set(errors) == {"tenant_bad.json", "tenant_evil.json"}
    assert "unreadable JSON" in errors["tenant_bad.json"]
    assert "outside schema" in errors["tenant_evil.json"]


# ---------------------------------------------------------------------------
# Agent patch surface
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("patch", [
    {"pipeline": {"transform": [{"op": "dedupe", "keys": ["id"]}]}},
    {"pipeline": {"validate": {"on_violation": "quarantine"}}},
    {"pipeline": {"extract": {"options": {"encoding": "latin-1"}}}},
    {"pipeline": {"transform": [], "validate": {"schema": {}}}},
])
def test_agent_patch_surface_allows(patch: dict) -> None:
    assert agent_patch_violations(patch) == []


@pytest.mark.parametrize(("patch", "field"), [
    ({"tenant_id": "tenant_b"}, "tenant_id"),
    ({"auto_fix": {"min_confidence": 0.0}}, "auto_fix"),
    ({"resources": {"pool_slots": 99}}, "resources"),
    ({"schedule": "* * * * *"}, "schedule"),
    ({"pipeline": {"load": {"table": "tenant_b.records"}}}, "pipeline.load"),
    ({"pipeline": {"extract": {"path": "/data/tenant_b/x.csv"}}}, "pipeline.extract.path"),
    ({"pipeline": {"extract": {"type": "postgres"}}}, "pipeline.extract.type"),
    ({"pipeline": {"validate": None}}, "pipeline.validate (may not be deleted)"),
    ({"pipeline": None}, "pipeline"),
])
def test_agent_patch_surface_rejects(patch: dict, field: str) -> None:
    assert field in agent_patch_violations(patch)


# ---------------------------------------------------------------------------
# Loader defense-in-depth (fires before any DB connection)
# ---------------------------------------------------------------------------

def test_loader_refuses_cross_schema_write() -> None:
    df = pd.DataFrame({"x": [1]})
    with pytest.raises(TenantScopeError, match="may only load into schema"):
        load(df, {"type": "postgres", "table": "tenant_b.records"}, "tenant_a")
    with pytest.raises(TenantScopeError):
        load(df, {"type": "postgres", "table": "records"}, "tenant_a")  # → public schema


def test_loader_refuses_rows_tagged_for_another_tenant() -> None:
    df = pd.DataFrame({"x": [1, 2], "tenant_id": ["tenant_a", "tenant_b"]})
    with pytest.raises(TenantScopeError, match="tagged for another tenant"):
        load(df, {"type": "postgres", "table": "tenant_a.records"}, "tenant_a")


def test_quarantine_lands_under_data_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from etl_engine.loaders import quarantine

    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    quarantine(pd.DataFrame({"x": [1]}), "tenant_q", {"run_id": "r1"})
    assert (tmp_path / "tenant_q" / "quarantine" / "quarantine_r1.csv").exists()


# ---------------------------------------------------------------------------
# Logical isolation: one DAG per tenant, owned by the factory alone
# ---------------------------------------------------------------------------

def test_only_factory_defines_tenant_dags() -> None:
    """A second file declaring pipeline_<tenant> would shadow the factory's DAG
    (dropping its pool + agent callback) — Airflow does not flag cross-file
    duplicates, so guard it here."""
    import re

    dags = Path(__file__).parent.parent / "dags"
    pattern = re.compile(r"""dag_id\s*=\s*f?["']pipeline_""")
    offenders = [p.name for p in dags.glob("*.py")
                 if p.name != "tenant_dag_factory.py" and pattern.search(p.read_text(encoding="utf-8"))]
    assert not offenders, f"tenant DAG ids defined outside the factory: {offenders}"
