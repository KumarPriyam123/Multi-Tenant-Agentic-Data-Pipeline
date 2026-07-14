"""Sandboxed dry-run of a candidate config on a small data sample.

The dry-run reuses the REAL ETLEngine but rewires it to be side-effect-free:
  - extract  → a temp CSV of sample rows (never the live source),
  - load     → a temp CSV sink (never Postgres / tenant tables),
  - run_ctx  → {"dry_run": True} so no meta.pipeline_runs row is written.

If the candidate config raises on the sample, the patch is unsafe and the
validator rejects it. Nothing here executes LLM-authored code — it only runs
the config-driven engine that already exists.
"""
from __future__ import annotations

import copy
import tempfile
from pathlib import Path
from typing import Any

import pandas as pd


def sample_input(ctx: dict[str, Any], n: int = 200) -> pd.DataFrame:
    """Return a small sample of the tenant's input for the dry-run.

    Preference order: explicit ctx['sample_path'] → the tenant's rendered
    extract CSV → an empty frame (schema/transform-only checks still run).
    """
    sample_path = ctx.get("sample_path")
    if sample_path and Path(sample_path).exists():
        return pd.read_csv(sample_path, nrows=n)

    cfg = ctx.get("config", {})
    extract = cfg.get("pipeline", {}).get("extract", {})
    path = extract.get("path")
    if extract.get("type") == "csv" and path:
        ds = ctx.get("ds", "")
        rendered = path.replace("{{ ds }}", str(ds))
        p = Path(rendered)
        if p.exists():
            return pd.read_csv(p, nrows=n)

    return pd.DataFrame()


def dry_run(candidate_config: dict[str, Any], sample: pd.DataFrame) -> dict[str, int]:
    """Run the candidate config on `sample` in an isolated sandbox.

    Raises whatever the engine raises if the config is unsafe/broken; returns
    the metrics dict on success. No live source or destination is touched.
    """
    from etl_engine.engine import ETLEngine  # noqa: PLC0415

    cfg = copy.deepcopy(candidate_config)
    with tempfile.TemporaryDirectory() as tmp:
        src = Path(tmp) / "sample_in.csv"
        sink = Path(tmp) / "sample_out.csv"
        sample.to_csv(src, index=False)

        cfg["pipeline"]["extract"] = {"type": "csv", "path": str(src)}
        cfg["pipeline"]["load"] = {"type": "csv", "path": str(sink)}

        run_ctx = {"dry_run": True, "run_id": "sandbox", "ds": "sandbox"}
        return ETLEngine(cfg, run_ctx=run_ctx).run()
