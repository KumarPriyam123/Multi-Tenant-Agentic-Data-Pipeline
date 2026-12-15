"""Phase 1 acceptance tests for the ETL engine.

Covers: each transform op, validator modes, extractors, quarantine sink,
and an end-to-end CSV → Postgres run with bad rows quarantined.
Postgres tests are skipped automatically when no instance is reachable.
"""
from __future__ import annotations

import json
import os
from pathlib import Path

import pandas as pd
import pytest

from config.schema import validate_config_schema, validate_tenant_config
from etl_engine.extractors import extract
from etl_engine.loaders import load, quarantine
from etl_engine.transformers import apply, _REGISTRY
from etl_engine.validators import check

# ---------------------------------------------------------------------------
# Postgres availability gate
# ---------------------------------------------------------------------------

POSTGRES_DSN = os.environ.get(
    "POSTGRES_DSN",
    "postgresql://tenant_admin:changeme@localhost:5434/tenant_platform",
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


# ---------------------------------------------------------------------------
# Shared fixtures
# ---------------------------------------------------------------------------


@pytest.fixture()
def raw_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "e-mail": ["alice@x.com", "bob@x.com", None, "alice@x.com"],
            "amt": ["10.5", "20.0", "5.0", "10.5"],
            "age": ["25", "N/A", "15", "25"],
            "order_id": [1, 2, 3, 1],
        }
    )


# ---------------------------------------------------------------------------
# Config schema tests
# ---------------------------------------------------------------------------


def test_schema_valid_config() -> None:
    cfg = {
        "tenant_id": "tenant_a",
        "schedule": "@hourly",
        "resources": {"pool": "p", "pool_slots": 2, "max_active_runs": 1},
        "pipeline": {
            "extract": {"type": "csv", "path": "/tmp/x.csv"},
            "transform": [{"op": "rename", "map": {"a": "b"}}],
            "load": {"type": "postgres", "table": "t.r"},
        },
    }
    ok, err = validate_config_schema(cfg)
    assert ok, err


def test_schema_rejects_bad_tenant_id() -> None:
    cfg = {
        "tenant_id": "Tenant-A!",  # uppercase + special char
        "schedule": "@hourly",
        "resources": {"pool": "p", "pool_slots": 1, "max_active_runs": 1},
        "pipeline": {
            "extract": {"type": "csv"},
            "transform": [],
            "load": {"type": "csv"},
        },
    }
    ok, _ = validate_config_schema(cfg)
    assert not ok


def test_schema_rejects_unknown_op() -> None:
    cfg = {
        "tenant_id": "tenant_b",
        "schedule": "@daily",
        "resources": {"pool": "p", "pool_slots": 1, "max_active_runs": 1},
        "pipeline": {
            "extract": {"type": "csv"},
            "transform": [{"op": "does_not_exist"}],
            "load": {"type": "csv"},
        },
    }
    ok, _ = validate_config_schema(cfg)
    assert not ok


def test_tenant_a_json_valid() -> None:
    path = Path(__file__).parent.parent / "tenants" / "tenant_a.json"
    cfg = json.loads(path.read_text())
    ok, err = validate_config_schema(cfg)
    assert ok, err


# ---------------------------------------------------------------------------
# Transform op unit tests
# ---------------------------------------------------------------------------


def test_op_rename(raw_df: pd.DataFrame) -> None:
    out = apply(raw_df, {"op": "rename", "map": {"e-mail": "email", "amt": "amount"}})
    assert "email" in out.columns
    assert "amount" in out.columns
    assert "e-mail" not in out.columns
    assert "amt" not in out.columns


def test_op_cast_numeric(raw_df: pd.DataFrame) -> None:
    df = apply(raw_df, {"op": "rename", "map": {"amt": "amount", "e-mail": "email"}})
    out = apply(df, {"op": "cast", "columns": {"amount": "float"}})
    assert out["amount"].dtype == float


@pytest.mark.parametrize("dtype", ["bool", "boolean"])
def test_cast_parses_text_flags_without_changing_source(dtype: str) -> None:
    flags = ["false", "0", " TRUE ", "1", "False", True, 0]
    df = pd.DataFrame({"paid": flags}, index=range(10, 17))
    out = apply(df, {"op": "cast", "columns": {"paid": dtype}})
    assert out["paid"].tolist() == [False, False, True, True, False, True, False]
    assert str(out["paid"].dtype) == dtype
    assert out.index.equals(df.index)
    assert df["paid"].tolist() == flags


def test_cast_nullable_boolean_preserves_missing_values() -> None:
    df = pd.DataFrame({"paid": ["0", None, "true"]})
    out = apply(df, {"op": "cast", "columns": {"paid": "boolean"}})
    assert out["paid"].isna().tolist() == [False, True, False]


@pytest.mark.parametrize("value", ["unknown", "", "2"])
def test_cast_rejects_ambiguous_text_flags(value: str) -> None:
    df = pd.DataFrame({"paid": ["true", value]})
    with pytest.raises(ValueError, match="paid"):
        apply(df, {"op": "cast", "columns": {"paid": "bool"}})


def test_op_cast_raises_on_bad_data() -> None:
    df = pd.DataFrame({"x": ["not_a_number"]})
    with pytest.raises((ValueError, TypeError)):
        apply(df, {"op": "cast", "columns": {"x": "float"}})


def test_op_drop_nulls(raw_df: pd.DataFrame) -> None:
    df = apply(raw_df, {"op": "rename", "map": {"e-mail": "email", "amt": "amount"}})
    out = apply(df, {"op": "drop_nulls", "columns": ["email"]})
    assert out["email"].notna().all()
    assert len(out) == 3  # one None email dropped


def test_op_fillna() -> None:
    df = pd.DataFrame({"x": [1.0, None, 3.0], "y": [None, "b", None]})
    out = apply(df, {"op": "fillna", "values": {"x": 0.0, "y": "UNKNOWN"}})
    assert out["x"].isna().sum() == 0
    assert out["y"].isna().sum() == 0
    assert out["y"].iloc[0] == "UNKNOWN"


def test_op_filter() -> None:
    df = pd.DataFrame({"amount": [10.0, -5.0, 0.0, 20.0]})
    out = apply(df, {"op": "filter", "expr": "amount > 0"})
    assert list(out["amount"]) == [10.0, 20.0]


def test_op_dedupe(raw_df: pd.DataFrame) -> None:
    df = apply(raw_df, {"op": "rename", "map": {"e-mail": "email", "amt": "amount"}})
    out = apply(df, {"op": "dedupe", "keys": ["email", "order_id"]})
    assert len(out) == 3  # (alice@x.com, 1) duplicated


def test_op_derive() -> None:
    df = pd.DataFrame({"amount": [10.0, 20.0, 30.0]})
    out = apply(df, {"op": "derive", "column": "amount_with_tax", "expr": "amount * 1.1"})
    assert "amount_with_tax" in out.columns
    assert abs(out["amount_with_tax"].iloc[0] - 11.0) < 0.001


def test_op_map_values() -> None:
    df = pd.DataFrame({"age": ["25", "N/A", "30", "N/A"]})
    out = apply(df, {"op": "map_values", "column": "age", "map": {"N/A": None}})
    assert out["age"].isna().sum() == 2
    assert out["age"].iloc[0] == "25"


def test_unknown_op_raises() -> None:
    df = pd.DataFrame({"x": [1]})
    with pytest.raises((ValueError, KeyError)):
        apply(df, {"op": "no_such_op"})


def test_all_ops_registered() -> None:
    expected = {"rename", "cast", "drop_nulls", "fillna", "filter", "dedupe", "derive", "map_values"}
    assert expected <= set(_REGISTRY.keys())


# ---------------------------------------------------------------------------
# Validator tests
# ---------------------------------------------------------------------------


def test_validator_quarantine_mode() -> None:
    df = pd.DataFrame(
        {
            "email": ["a@x.com", None, "c@x.com"],
            "amount": [10.0, 5.0, -1.0],
            "age": [25.0, 30.0, 200.0],
        }
    )
    cfg = {
        "schema": {
            "email": {"type": "string", "required": True},
            "amount": {"type": "float", "min": 0},
            "age": {"type": "float", "min": 0, "max": 120},
        },
        "on_violation": "quarantine",
    }
    good, bad = check(df, cfg)
    assert len(good) == 1
    assert len(bad) == 2
    assert good["email"].iloc[0] == "a@x.com"


@pytest.mark.parametrize("kind", ["float", "number", "int", "integer"])
def test_numeric_csv_values_are_checked_without_rewriting_rows(kind: str) -> None:
    df = pd.DataFrame({"n": ["0", "oops", None, "-1", "10", "11", "1.5"]},
                      index=[7, 9, 10, 11, 13, 14, 20])
    original = df.copy()
    cfg = {"schema": {"n": {"type": kind, "min": 0, "max": 10}}}
    good, bad = check(df, cfg)
    valid = [7, 10, 13] if kind in ("int", "integer") else [7, 10, 13, 20]
    pd.testing.assert_frame_equal(good, original.loc[valid])
    pd.testing.assert_frame_equal(bad, original.drop(valid))
    pd.testing.assert_frame_equal(df, original)


def test_numeric_rules_without_bounds_reject_invalid_and_nonfinite_values() -> None:
    df = pd.DataFrame({"n": ["7", "bad", "inf", "-inf", pd.NA]}, dtype="string")
    cfg = {"schema": {"n": {"type": "number", "required": True}}}
    good, bad = check(df, cfg)
    assert good.index.tolist() == [0]
    assert bad.index.tolist() == [1, 2, 3, 4]


def test_numeric_fail_mode_reports_bad_rows_instead_of_comparison_error() -> None:
    df = pd.DataFrame({"n": ["1", "oops"]})
    cfg = {"schema": {"n": {"type": "int", "min": 0}}, "on_violation": "fail"}
    with pytest.raises(ValueError, match="Validation failed: 1 bad rows"):
        check(df, cfg)


def test_validator_fail_mode() -> None:
    df = pd.DataFrame({"email": [None], "amount": [10.0], "age": [25.0]})
    cfg = {
        "schema": {"email": {"type": "string", "required": True}},
        "on_violation": "fail",
    }
    with pytest.raises(ValueError):
        check(df, cfg)


def test_validator_all_good_no_bad() -> None:
    df = pd.DataFrame({"email": ["x@y.com"], "amount": [5.0]})
    cfg = {
        "schema": {
            "email": {"type": "string", "required": True},
            "amount": {"type": "float", "min": 0},
        },
        "on_violation": "quarantine",
    }
    good, bad = check(df, cfg)
    assert len(good) == 1
    assert len(bad) == 0


# ---------------------------------------------------------------------------
# Extractor tests (no Postgres required)
# ---------------------------------------------------------------------------


def test_extract_csv(tmp_path: Path) -> None:
    csv_file = tmp_path / "input.csv"
    csv_file.write_text("name,value\nalice,1\nbob,2\n")
    df = extract({"type": "csv", "path": str(csv_file)}, {})
    assert len(df) == 2
    assert list(df.columns) == ["name", "value"]


def test_extract_json(tmp_path: Path) -> None:
    json_file = tmp_path / "input.json"
    json_file.write_text('[{"name": "alice", "value": 1}, {"name": "bob", "value": 2}]')
    df = extract({"type": "json", "path": str(json_file)}, {})
    assert len(df) == 2


def test_extract_csv_with_run_ctx(tmp_path: Path) -> None:
    csv_file = tmp_path / "2026-06-03.csv"
    csv_file.write_text("id,v\n1,10\n")
    df = extract(
        {"type": "csv", "path": str(tmp_path / "{{ ds }}.csv")},
        {"ds": "2026-06-03"},
    )
    assert len(df) == 1


# ---------------------------------------------------------------------------
# Quarantine sink test
# ---------------------------------------------------------------------------


def test_quarantine_writes_csv(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    bad = pd.DataFrame({"email": [None], "amount": [-1.0]})
    quarantine(bad, "tenant_test", {"run_id": "run_abc123"})
    out_path = tmp_path / "data" / "tenant_test" / "quarantine" / "quarantine_run_abc123.csv"
    assert out_path.exists()
    loaded = pd.read_csv(out_path)
    assert len(loaded) == 1


# ---------------------------------------------------------------------------
# CSV loader test (no Postgres required)
# ---------------------------------------------------------------------------


def test_load_csv(tmp_path: Path) -> None:
    df = pd.DataFrame({"email": ["a@x.com"], "amount": [9.99]})
    dest = str(tmp_path / "out" / "result.csv")
    load(df, {"type": "csv", "path": dest}, "tenant_x")
    loaded = pd.read_csv(dest)
    assert len(loaded) == 1


# ---------------------------------------------------------------------------
# End-to-end: CSV → transform → validate → Postgres (requires running DB)
# ---------------------------------------------------------------------------


@requires_postgres
def test_e2e_csv_to_postgres(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Happy-path: good rows land in Postgres; bad rows go to quarantine."""
    import psycopg2  # noqa: PLC0415

    # Seed CSV: 4 rows — 2 good, 1 null email (quarantined), 1 age > 120 (quarantined)
    csv_path = tmp_path / "input.csv"
    csv_path.write_text(
        "e-mail,amt,age,order_id\n"
        "alice@x.com,15.0,30,1\n"
        "bob@x.com,25.0,40,2\n"
        ",10.0,25,3\n"                  # null email → quarantine
        "carol@x.com,5.0,200,4\n"       # age > 120 → quarantine
    )

    table = "test_p1_e2e.records"
    schema = "test_p1_e2e"

    # Pre-clean the target table
    with psycopg2.connect(POSTGRES_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
            cur.execute(f'DROP TABLE IF EXISTS {schema}."records"')
        conn.commit()

    config = {
        "tenant_id": schema,  # loader only writes into the tenant's own schema
        "pipeline": {
            "extract": {"type": "csv", "path": str(csv_path)},
            "transform": [
                {"op": "rename", "map": {"e-mail": "email", "amt": "amount"}},
                {"op": "cast", "columns": {"amount": "float", "age": "float"}},
            ],
            "validate": {
                "schema": {
                    "email": {"type": "string", "required": True},
                    "age": {"type": "float", "min": 0, "max": 120},
                },
                "on_violation": "quarantine",
            },
            "load": {
                "type": "postgres",
                "table": table,
                "mode": "replace",
                "conn_str": POSTGRES_DSN,
            },
        },
    }

    from etl_engine.engine import ETLEngine  # noqa: PLC0415

    monkeypatch_cwd = tmp_path
    monkeypatch.chdir(monkeypatch_cwd)  # quarantine is relative to $DATA_DIR (default ./data)
    monkeypatch.delenv("DATA_DIR", raising=False)

    metrics = ETLEngine(config, run_ctx={"run_id": "e2e_test_01"}).run()

    assert metrics["extracted"] == 4
    assert metrics["loaded"] == 2
    assert metrics["quarantined"] == 2

    # Confirm rows are actually in Postgres
    with psycopg2.connect(POSTGRES_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM {schema}."records"')
            count = cur.fetchone()[0]
    assert count == 2

    # Confirm quarantine file written
    qdir = monkeypatch_cwd / "data" / schema / "quarantine"
    qfiles = list(qdir.glob("*.csv"))
    assert len(qfiles) == 1
    bad_df = pd.read_csv(qfiles[0])
    assert len(bad_df) == 2

    # Teardown
    with psycopg2.connect(POSTGRES_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        conn.commit()


@requires_postgres
def test_cast_error_propagates(tmp_path: Path) -> None:
    """cast op raises naturally on bad data — this is how the agent catches failures."""
    csv_path = tmp_path / "bad.csv"
    csv_path.write_text("email,amount\nalice@x.com,not_a_number\n")

    config = {
        "tenant_id": "test_p1_cast",
        "pipeline": {
            "extract": {"type": "csv", "path": str(csv_path)},
            "transform": [{"op": "cast", "columns": {"amount": "float"}}],
            "load": {
                "type": "postgres",
                "table": "test_p1_cast.records",
                "conn_str": POSTGRES_DSN,
            },
        },
    }
    from etl_engine.engine import ETLEngine  # noqa: PLC0415

    with pytest.raises((ValueError, TypeError)):
        ETLEngine(config).run()
