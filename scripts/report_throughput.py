"""Report measured throughput from meta.pipeline_runs (architecture.md §12.1).

Prints SUM(rows_loaded) over the last day — the *observed* 50K+ number — plus a
per-tenant breakdown and evidence that runs overlapped in time (concurrency).

Usage:
    python scripts/report_throughput.py
    python scripts/report_throughput.py --interval "1 day"
"""
from __future__ import annotations

import argparse
import os
import sys

_DSN = os.environ.get(
    "POSTGRES_DSN", "postgresql://tenant_admin:changeme@localhost:5434/tenant_platform"
)


def _parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Throughput report from meta.pipeline_runs")
    p.add_argument("--interval", default="1 day", help="lookback window, e.g. '1 day', '7 days'")
    p.add_argument("--dsn", default=_DSN, help="Postgres DSN")
    return p.parse_args()


def main() -> None:
    args = _parse_args()
    import psycopg2  # noqa: PLC0415

    with psycopg2.connect(args.dsn, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"""SELECT COALESCE(SUM(rows_loaded), 0), COUNT(*)
                    FROM meta.pipeline_runs
                    WHERE started_at >= now() - interval '{args.interval}'"""
            )
            total, run_count = cur.fetchone()

            cur.execute(
                f"""SELECT tenant_id,
                           COUNT(*) AS runs,
                           COALESCE(SUM(rows_extracted), 0),
                           COALESCE(SUM(rows_loaded), 0),
                           COALESCE(SUM(rows_quarantined), 0)
                    FROM meta.pipeline_runs
                    WHERE started_at >= now() - interval '{args.interval}'
                    GROUP BY tenant_id
                    ORDER BY tenant_id"""
            )
            per_tenant = cur.fetchall()

            # Concurrency evidence: max number of runs whose [started, finished]
            # windows overlap at any instant in the window.
            cur.execute(
                f"""WITH ev AS (
                        SELECT started_at AS t, 1 AS d FROM meta.pipeline_runs
                        WHERE started_at >= now() - interval '{args.interval}'
                        UNION ALL
                        SELECT COALESCE(finished_at, started_at), -1 FROM meta.pipeline_runs
                        WHERE started_at >= now() - interval '{args.interval}'
                    )
                    SELECT COALESCE(MAX(running), 0) FROM (
                        SELECT SUM(d) OVER (ORDER BY t, d DESC) AS running FROM ev
                    ) s"""
            )
            max_concurrent = cur.fetchone()[0]

    print(f"\nThroughput over last {args.interval} (from meta.pipeline_runs):")
    print("-" * 56)
    print(f"{'tenant':<12}{'runs':>6}{'extracted':>12}{'loaded':>10}{'quar.':>8}")
    for tid, runs, ext, ld, quar in per_tenant:
        print(f"{tid:<12}{runs:>6}{ext:>12,}{ld:>10,}{quar:>8,}")
    print("-" * 56)
    print(f"Runs recorded:      {run_count}")
    print(f"Max concurrent runs: {max_concurrent}")
    print(f"\n>>> ROWS LOADED / DAY: {total:,}  "
          f"({'PASS >= 50,000' if total >= 50_000 else 'below 50,000'})\n")

    sys.exit(0 if total >= 50_000 else 1)


if __name__ == "__main__":
    main()
