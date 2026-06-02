"""Phase 0 smoke test — verifies the scaffold imports cleanly."""
from __future__ import annotations


def test_config_schema_importable() -> None:
    from config.schema import validate_tenant_config, TENANT_SCHEMA
    assert isinstance(TENANT_SCHEMA, dict)


def test_config_patch_importable() -> None:
    from config.patch import apply_merge_patch
    result = apply_merge_patch({"a": 1, "b": 2}, {"b": 99, "c": 3})
    assert result == {"a": 1, "b": 99, "c": 3}


def test_etl_engine_importable() -> None:
    from etl_engine import engine, extractors, transformers, validators, loaders
    from etl_engine.engine import ETLEngine
    assert callable(ETLEngine)


def test_transformers_registry() -> None:
    from etl_engine.transformers import op, _REGISTRY, apply_transform
    import pandas as pd

    @op("noop")
    def noop(df: pd.DataFrame, step: dict) -> pd.DataFrame:  # registry fn takes (df, step)
        return df

    df = pd.DataFrame({"x": [1, 2, 3]})
    out = apply_transform(df, {"op": "noop"})
    assert list(out["x"]) == [1, 2, 3]


def test_agents_importable() -> None:
    import agents.llm
    import agents.callbacks
    import agents.classifier
    import agents.diagnoser
    import agents.validator
    import agents.router
    import agents.sandbox
    import agents.store


def test_ml_importable() -> None:
    import ml.make_dataset
    import ml.train


def test_scripts_importable() -> None:
    import scripts.gen_synthetic_data
    import scripts.onboard_tenant
