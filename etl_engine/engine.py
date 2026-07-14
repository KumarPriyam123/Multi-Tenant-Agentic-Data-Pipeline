"""Core ETL orchestration engine — Airflow-independent.

ETLEngine takes a config dict and a run context, then drives:
    Extract → Transform chain → Validate → Load

Returns a metrics dict: {extracted, loaded, quarantined}.
"""
from __future__ import annotations

from typing import Any

from etl_engine import extractors, loaders, metrics as _metrics, transformers, validators


class ETLEngine:
    def __init__(
        self, config: dict[str, Any], run_ctx: dict[str, Any] | None = None
    ) -> None:
        self.config = config
        self.pipeline = config["pipeline"]
        self.tenant_id = config["tenant_id"]
        self.run_ctx = run_ctx or {}
        self.metrics: dict[str, int] = {
            "extracted": 0,
            "loaded": 0,
            "quarantined": 0,
        }

    def run(self) -> dict[str, int]:
        started_at = _metrics._utcnow()
        status = "failed"
        try:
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
            status = "quarantined" if self.metrics["quarantined"] else "success"
            return self.metrics
        finally:
            self._record(started_at, status)

    def _record(self, started_at: Any, status: str) -> None:
        """Best-effort write of one meta.pipeline_runs row. Skipped on dry-run."""
        if self.run_ctx.get("dry_run"):
            return
        dag_run_id = str(
            self.run_ctx.get("dag_run_id")
            or self.run_ctx.get("run_id")
            or "manual"
        )
        _metrics.record_run(
            dsn=_metrics.resolve_dsn(self.config, self.run_ctx),
            tenant_id=self.tenant_id,
            dag_run_id=dag_run_id,
            started_at=started_at,
            finished_at=_metrics._utcnow(),
            status=status,
            metrics=self.metrics,
        )
