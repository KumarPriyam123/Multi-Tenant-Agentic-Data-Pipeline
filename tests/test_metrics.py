"""Phase 7 — metrics rollup + MTTR model.

MTTR model is pure and tested without a DB; the rollup persistence test is
Postgres-gated.
"""
from __future__ import annotations

import os

import pytest

from scripts import mttr_report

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


def test_mttr_model_auto_and_escalated(monkeypatch: pytest.MonkeyPatch) -> None:
    # 2 auto-applied (resolved at ~0s), 2 escalated (+10 min human review)
    monkeypatch.setattr(
        mttr_report, "_fetch_cases",
        lambda dsn: [("auto_applied", 0.0), ("auto_applied", 0.0),
                     ("escalated", 0.0), ("escalated", 0.0)],
    )
    r = mttr_report.report(baseline_min=30.0, human_review_min=10.0, dsn="x")
    assert r["auto"] == 2 and r["escalated"] == 2
    assert r["agent_min"] == pytest.approx(5.0)          # (0+0+10+10)/4
    assert r["reduction_pct"] == pytest.approx(83.3, abs=0.5)


def test_mttr_model_no_data(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(mttr_report, "_fetch_cases", lambda dsn: [])
    r = mttr_report.report(baseline_min=30.0, human_review_min=10.0, dsn="x")
    assert r["n"] == 0
    assert "estimate" in r["source"]
    assert r["reduction_pct"] > 0


@requires_postgres
def test_rollup_writes_daily_metrics() -> None:
    import psycopg2  # noqa: PLC0415

    from scripts.rollup_metrics import rollup

    day = "2026-07-14"  # simulated-day data lives here
    rows = rollup(day, POSTGRES_DSN)
    assert any(r["tenant"] == "_ALL_" for r in rows)

    with psycopg2.connect(POSTGRES_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT rows_loaded, run_count FROM meta.daily_metrics "
                "WHERE day = %s AND tenant_id = '_ALL_'",
                (day,),
            )
            row = cur.fetchone()
    assert row is not None
    assert row[0] >= 0 and row[1] >= 0
