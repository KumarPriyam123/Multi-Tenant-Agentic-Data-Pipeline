"""Core ETL orchestration engine — Airflow-independent.

ETLEngine takes a config dict and a run context, then drives:
    Extract → Transform chain → Validate → Load

Returns a metrics dict: {extracted, loaded, quarantined}.
"""
from __future__ import annotations

from typing import Any

from etl_engine import extractors, loaders, transformers, validators


class ETLEngine:
    def __init__(
        self, config: dict[str, Any], run_ctx: dict[str, Any] | None = None
    ) -> None:
        self.pipeline = config["pipeline"]
        self.tenant_id = config["tenant_id"]
        self.run_ctx = run_ctx or {}
        self.metrics: dict[str, int] = {
            "extracted": 0,
            "loaded": 0,
            "quarantined": 0,
        }

    def run(self) -> dict[str, int]:
        df = extractors.extract(self.pipeline["extract"], self.run_ctx)
        self.metrics["extracted"] = len(df)

        for step in self.pipeline.get("transform", []):
            df = transformers.apply(df, step)

        if "validate" in self.pipeline:
            df, bad = validators.check(df, self.pipeline["validate"])
            self.metrics["quarantined"] = len(bad)
            if len(bad):
                loaders.quarantine(bad, self.tenant_id, self.run_ctx)

        loaders.load(df, self.pipeline["load"], self.tenant_id)
        self.metrics["loaded"] = len(df)
        return self.metrics
