"""Nightly metrics rollup -> meta.daily_metrics (architecture.md §14).

Per tenant per day, from the metadata tables:
  - throughput            SUM(rows_loaded)
  - run_success_rate      success runs / total runs
  - quarantine_rate       quarantined rows / extracted rows
  - classifier_accuracy   predicted==true over newly-labeled error_events
  - proposal_count        fix_proposals in the window
  - auto_apply_rate       auto_applied / proposals
  - acceptance_rate       (auto_applied + accepted) / proposals
  - mttr_seconds          avg(fix_proposals.decided_at - error_events.occurred_at)

Idempotent: upserts one row per (day, tenant_id). A `_ALL_` row aggregates the
platform. Wire the thin DAG in dags/metrics_rollup_dag.py to run this nightly.

Usage:
    python scripts/rollup_metrics.py                # roll up "today"
    python scripts/rollup_metrics.py --date 2026-07-15
"""
from __future__ import annotations

import argparse
import os
import sys
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

_DSN = os.environ.get(
    "POSTGRES_DSN", "postgresql://tenant_admin:changeme@localhost:5434/tenant_platform"
)

_DDL = """
CREATE TABLE IF NOT EXISTS meta.daily_metrics (
    day                 DATE NOT NULL,
    tenant_id           TEXT NOT NULL,
    rows_loaded         BIGINT DEFAULT 0,
    run_count           INT DEFAULT 0,
    run_success_rate    NUMERIC,
    quarantine_rate     NUMERIC,
    classifier_accuracy NUMERIC,
    proposal_count      INT DEFAULT 0,
    auto_apply_rate     NUMERIC,
    acceptance_rate     NUMERIC,
    mttr_seconds        NUMERIC,
    computed_at         TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (day, tenant_id)
);
"""

# Per-(day,tenant) rollup. tenant filter is parameterised so the same query
# computes both per-tenant rows and the platform-wide `_ALL_` row.
_ROLLUP_SQL = """
WITH runs AS (
    SELECT * FROM meta.pipeline_runs
    WHERE started_at::date = %(day)s
      AND (%(all)s OR tenant_id = %(tenant)s)
),
events AS (
    SELECT ee.*, fp.outcome, fp.decided_at
    FROM meta.error_events ee
    LEFT JOIN meta.fix_proposals fp ON fp.event_id = ee.event_id
    WHERE ee.occurred_at::date = %(day)s
      AND (%(all)s OR ee.tenant_id = %(tenant)s)
)
SELECT
    COALESCE(SUM(r.rows_loaded), 0)                                          AS rows_loaded,
    COUNT(r.run_id)                                                         AS run_count,
    AVG((r.status = 'success')::int)::numeric                              AS run_success_rate,
    CASE WHEN SUM(r.rows_extracted) > 0
         THEN SUM(r.rows_quarantined)::numeric / SUM(r.rows_extracted) END  AS quarantine_rate
FROM runs r;
"""

_EVENTS_SQL = """
WITH events AS (
    SELECT ee.event_id, ee.predicted_category, ee.true_category,
           ee.occurred_at, fp.outcome, fp.decided_at
    FROM meta.error_events ee
    LEFT JOIN meta.fix_proposals fp ON fp.event_id = ee.event_id
    WHERE ee.occurred_at::date = %(day)s
      AND (%(all)s OR ee.tenant_id = %(tenant)s)
)
SELECT
    AVG(CASE WHEN true_category IS NOT NULL
             THEN (predicted_category = true_category)::int END)::numeric    AS classifier_accuracy,
    COUNT(outcome)                                                           AS proposal_count,
    AVG((outcome = 'auto_applied')::int)::numeric                           AS auto_apply_rate,
    AVG((outcome IN ('auto_applied', 'accepted'))::int)::numeric           AS acceptance_rate,
    AVG(EXTRACT(EPOCH FROM (decided_at - occurred_at)))                     AS mttr_seconds
FROM events;
"""

_UPSERT = """
INSERT INTO meta.daily_metrics
    (day, tenant_id, rows_loaded, run_count, run_success_rate, quarantine_rate,
     classifier_accuracy, proposal_count, auto_apply_rate, acceptance_rate, mttr_seconds)
VALUES (%(day)s, %(tenant)s, %(rows_loaded)s, %(run_count)s, %(run_success_rate)s,
        %(quarantine_rate)s, %(classifier_accuracy)s, %(proposal_count)s,
        %(auto_apply_rate)s, %(acceptance_rate)s, %(mttr_seconds)s)
ON CONFLICT (day, tenant_id) DO UPDATE SET
    rows_loaded = EXCLUDED.rows_loaded,
    run_count = EXCLUDED.run_count,
    run_success_rate = EXCLUDED.run_success_rate,
    quarantine_rate = EXCLUDED.quarantine_rate,
    classifier_accuracy = EXCLUDED.classifier_accuracy,
    proposal_count = EXCLUDED.proposal_count,
    auto_apply_rate = EXCLUDED.auto_apply_rate,
    acceptance_rate = EXCLUDED.acceptance_rate,
    mttr_seconds = EXCLUDED.mttr_seconds,
    computed_at = now();
"""


def _tenants(cur) -> list[str]:
    cur.execute("SELECT DISTINCT tenant_id FROM meta.pipeline_runs")
    return sorted(t for (t,) in cur.fetchall())


def rollup(day: str, dsn: str = _DSN) -> list[dict]:
    """Compute and upsert daily_metrics for `day`. Returns the rows written."""
    import psycopg2  # noqa: PLC0415
    from psycopg2.extras import RealDictCursor  # noqa: PLC0415

    from agents.store import _ensure  # meta.* tables (incl. error_events/fix_proposals)

    written: list[dict] = []
    with psycopg2.connect(dsn) as conn:
        _ensure(conn)
        with conn.cursor() as cur:
            cur.execute(_DDL)
            tenant_ids = _tenants(cur)
        conn.commit()

        targets = [("_ALL_", True)] + [(t, False) for t in tenant_ids]
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            for tenant, is_all in targets:
                params = {"day": day, "tenant": tenant, "all": is_all}
                cur.execute(_ROLLUP_SQL, params)
                row = dict(cur.fetchone())
                cur.execute(_EVENTS_SQL, params)
                row.update(cur.fetchone())
                row.update({"day": day, "tenant": tenant})
                cur.execute(_UPSERT, row)
                written.append(row)
        conn.commit()
    return written


def main() -> None:
    p = argparse.ArgumentParser(description="Nightly metrics rollup")
    p.add_argument("--date", default=date.today().isoformat())
    p.add_argument("--dsn", default=_DSN)
    args = p.parse_args()

    rows = rollup(args.date, args.dsn)
    print(f"meta.daily_metrics upserted for {args.date}:")
    print(f"{'tenant':<12}{'loaded':>10}{'runs':>6}{'success':>9}{'quar':>7}{'props':>7}{'auto%':>7}{'mttr_s':>9}")
    for r in rows:
        def _f(v, pct=False):
            if v is None:
                return "-"
            return f"{v*100:.0f}%" if pct else f"{float(v):.0f}"
        print(f"{r['tenant']:<12}{int(r['rows_loaded']):>10}{r['run_count']:>6}"
              f"{_f(r['run_success_rate'], True):>9}{_f(r['quarantine_rate'], True):>7}"
              f"{r['proposal_count']:>7}{_f(r['auto_apply_rate'], True):>7}"
              f"{_f(r['mttr_seconds']):>9}")


if __name__ == "__main__":
    main()
