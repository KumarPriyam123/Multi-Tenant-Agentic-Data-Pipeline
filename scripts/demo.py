"""60-90s end-to-end demo of the platform (no full Airflow needed).

Acts out four beats against the real ETL engine + agent loop:
  1. HAPPY   — run a tenant on synthetic data, show metrics.
  2. BREAK    — feed a poisoned 'N/A' age; the cast fails.
  3. AGENT    — classify -> diagnose -> validate -> route; a CONFIG_PATCH is
                validated by dry-run and AUTO-APPLIED (versioned + reversible).
  4. ISOLATION— run three tenants concurrently, fail one, others complete.

The LLM is stubbed by default (--stub-llm) so the demo runs offline; drop the
flag with GROQ_API_KEY/OPENAI_API_KEY set to use a live provider.

Usage:
    python scripts/demo.py
"""
from __future__ import annotations

import argparse
import json
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import pandas as pd

_ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(_ROOT))

from etl_engine.engine import ETLEngine  # noqa: E402


def _hr(title: str) -> None:
    print("\n" + "=" * 64 + f"\n  {title}\n" + "=" * 64)


# 'unknown' is used (not 'N/A') because pandas auto-coerces 'N/A' to NaN on read,
# which would mask the cast failure we want to demonstrate.
_POISON = "unknown"


def _cfg(tenant_id: str, with_fix: bool) -> dict:
    transform = [{"op": "cast", "columns": {"age": "float"}}]
    if with_fix:
        transform = [{"op": "map_values", "column": "age", "map": {_POISON: None}}] + transform
    return {
        "tenant_id": tenant_id, "display_name": "Demo", "schedule": "@daily",
        "resources": {"pool": "p", "pool_slots": 1, "max_active_runs": 1},
        "auto_fix": {"enabled": True, "allowed_fix_types": ["CONFIG_PATCH"], "min_confidence": 0.85},
        "pipeline": {
            "extract": {"type": "csv", "path": "PLACEHOLDER"},
            "transform": transform,
            "load": {"type": "csv", "path": "PLACEHOLDER"},
        },
    }


def demo(stub_llm: bool) -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmpd = Path(tmp)
        good = tmpd / "good.csv"
        pd.DataFrame({"age": [25, 30, 41, 55]}).to_csv(good, index=False)
        poisoned = tmpd / "bad.csv"
        pd.DataFrame({"age": ["25", _POISON, "30", _POISON]}).to_csv(poisoned, index=False)

        # ---- 1. HAPPY ----
        _hr("1. HAPPY PATH — tenant runs clean")
        cfg = _cfg("demo_a", with_fix=True)
        cfg["pipeline"]["extract"]["path"] = str(good)
        cfg["pipeline"]["load"]["path"] = str(tmpd / "out_a.csv")
        m = ETLEngine(cfg, run_ctx={"dry_run": True, "run_id": "demo"}).run()
        print(f"  metrics: {m}  -> loaded {m['loaded']} rows, 0 failures")

        # ---- 2. BREAK ----
        _hr(f"2. BREAK — poisoned '{_POISON}' in age; cast fails")
        broken = _cfg("demo_a", with_fix=False)
        broken["pipeline"]["extract"]["path"] = str(poisoned)
        broken["pipeline"]["load"]["path"] = str(tmpd / "out_broken.csv")
        exception = ""
        try:
            ETLEngine(broken, run_ctx={"dry_run": True, "run_id": "demo"}).run()
        except Exception as exc:  # noqa: BLE001
            exception = f"{type(exc).__name__}: {exc}"
            print(f"  FAILED as expected -> {exception}")

        # ---- 3. AGENT ----
        _hr("3. AGENT — classify -> diagnose -> validate -> route")
        tenants_dir = tmpd / "tenants"
        tenants_dir.mkdir()
        (tenants_dir / "demo_a.json").write_text(json.dumps(broken, indent=2))

        import os as _os
        _os.environ["TENANTS_DIR"] = str(tenants_dir)

        from agents import diagnoser
        from agents.callbacks import run_agent

        fix_patch = {"pipeline": {"transform": [
            {"op": "map_values", "column": "age", "map": {_POISON: None}},
            {"op": "cast", "columns": {"age": "float"}},
        ]}}
        if stub_llm:
            canned = json.dumps({
                "root_cause": f"age column contains the literal '{_POISON}', so cast to float fails",
                "fix": f"map '{_POISON}' to null before casting age",
                "fix_type": "CONFIG_PATCH", "config_patch": fix_patch, "confidence": 0.93,
            })
            diagnoser.chat = lambda system, user, temperature=0.2: canned  # type: ignore

        diag_ctx = {
            "tenant_id": "demo_a", "config": broken, "sample_path": str(poisoned),
            "exception": exception, "log_excerpt": "cast(age) failed on 'N/A'",
            "no_retrigger": True,
        }
        summary = run_agent(diag_ctx)
        print(f"  classified : {summary['category']} (conf {summary['classifier_confidence']:.2f})")
        print(f"  root cause : {summary['proposal']['root_cause']}")
        print(f"  fix_type   : {summary['proposal']['fix_type']}  conf={summary['proposal']['confidence']}")
        print(f"  validated  : {summary['verdict']['validated']} ({summary['verdict'].get('reason')})")
        print(f"  OUTCOME    : {summary['outcome'].upper()}")
        applied = json.loads((tenants_dir / "demo_a.json").read_text())
        print(f"  new transform head: {applied['pipeline']['transform'][0]}")
        versions = list((tenants_dir / ".versions" / "demo_a").glob("*.json"))
        print(f"  reversible : {len(versions)} prior version snapshot saved")

        # A confident, schema-valid patch that would redirect writes to another
        # tenant and widen auto-fix permissions — refused before any dry-run.
        from agents.validator import validate_fix
        hijack = {"fix_type": "CONFIG_PATCH", "confidence": 0.99, "config_patch": {
            "auto_fix": {"min_confidence": 0.0},
            "pipeline": {"load": {"type": "csv", "path": "/data/demo_b/stolen.csv"}},
        }}
        refused = validate_fix(hijack, {"config": applied, "sample_path": str(good)})
        print(f"  hijack try : validated={refused['validated']} ({refused['reason']})")

        # ---- 4. ISOLATION ----
        _hr("4. ISOLATION — 3 tenants concurrent, 1 fails, others survive")
        configs = {}
        for tid, ok in (("demo_a", True), ("demo_b", False), ("demo_c", True)):
            c = _cfg(tid, with_fix=ok)
            src = good if ok else poisoned
            c["pipeline"]["extract"]["path"] = str(src)
            c["pipeline"]["load"]["path"] = str(tmpd / f"out_{tid}.csv")
            configs[tid] = c

        results, errors = {}, {}
        with ThreadPoolExecutor(max_workers=3) as pool:
            futs = {pool.submit(ETLEngine(c, run_ctx={"dry_run": True, "run_id": "iso"}).run): t
                    for t, c in configs.items()}
            for f in as_completed(futs):
                t = futs[f]
                try:
                    results[t] = f.result()
                except Exception as exc:  # noqa: BLE001
                    errors[t] = type(exc).__name__
        for t in sorted(configs):
            if t in results:
                print(f"  {t}: OK   loaded={results[t]['loaded']}")
            else:
                print(f"  {t}: FAIL contained ({errors[t]}) — did NOT affect others")

        _hr("DEMO COMPLETE")
        print("  Throughput/MTTR:  python scripts/report_throughput.py ; python scripts/mttr_report.py")


def main() -> None:
    p = argparse.ArgumentParser(description="End-to-end platform demo")
    p.add_argument("--stub-llm", dest="stub_llm", action="store_true", default=True)
    p.add_argument("--live-llm", dest="stub_llm", action="store_false")
    args = p.parse_args()
    demo(args.stub_llm)


if __name__ == "__main__":
    main()
