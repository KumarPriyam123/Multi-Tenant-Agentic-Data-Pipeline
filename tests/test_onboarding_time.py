"""§12.3 — "< 5 minutes onboarding" timed test (architecture §10.3).

Start a timer, drop a new tenant config (copied from an existing one and
edited — no code), run onboard_tenant.py, reach the first successful run, stop
the timer, assert < 300 s.

Two variants:
  • test_onboarding_under_five_minutes — always runs when Postgres is up. The
    "first run" executes exactly what the DAG task does (load-time gate →
    connection → ETLEngine), and DAG pickup is checked with the same discovery
    function the DAG factory calls.
  • test_onboarding_live_airflow — the literal end-to-end version against the
    docker-compose stack: the real factory picks the file up, the scheduler runs
    it, the timer stops on the first `success` DAG run. Opt-in:
        ONBOARDING_LIVE_AIRFLOW=1 [AIRFLOW_API_URL=...] pytest tests/test_onboarding_time.py

Plus fail-fast checks: a misconfigured tenant is rejected before anything is
created, which is what keeps onboarding both fast and safe.
"""
from __future__ import annotations

import json
import os
import shutil
import time
import uuid
from datetime import date
from pathlib import Path

import pandas as pd
import pytest

from config.loader import discover_tenant_configs, load_tenant_config
from etl_engine.engine import ETLEngine
from scripts.onboard_tenant import OnboardingError, onboard

_REPO = Path(__file__).parent.parent
_TENANTS = _REPO / "tenants"
TIME_BUDGET_S = 300.0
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


# ---------------------------------------------------------------------------
# Helpers: the "copy an existing config and edit the fields" step, scripted
# ---------------------------------------------------------------------------

def _new_tenant_config(tid: str, data_root: str, path_tail: str) -> dict:
    """§10.3 step 1-2: cp tenants/tenant_a.json → <tid>.json and edit the fields."""
    cfg = json.loads((_TENANTS / "tenant_a.json").read_text())
    cfg["tenant_id"] = tid
    cfg["display_name"] = f"Onboarding probe {tid}"
    cfg["resources"]["pool"] = f"{tid}_pool"
    cfg["pipeline"]["extract"]["path"] = f"{data_root}/{tid}/input/{path_tail}"
    cfg["pipeline"]["load"]["conn_id"] = f"{tid}_db"
    cfg["pipeline"]["load"]["table"] = f"{tid}.records"
    return cfg


def _input_frame(n: int = 50) -> pd.DataFrame:
    """Raw rows in tenant_a's source shape; all valid → all n rows load."""
    return pd.DataFrame({
        "e-mail": [f"user{i}@probe.test" for i in range(n)],
        "amt": [f"{10 + i}.50" for i in range(n)],
        "age": [str(20 + i % 60) for i in range(n)],
        "order_id": list(range(1, n + 1)),
    })


def _cleanup_db(tid: str) -> None:
    import psycopg2  # noqa: PLC0415
    from psycopg2 import sql  # noqa: PLC0415

    with psycopg2.connect(POSTGRES_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(tid)))
            cur.execute("SELECT to_regclass('meta.fix_proposals'), to_regclass('meta.error_events')")
            if all(cur.fetchone()):  # agent tables exist → clear anything a failed run left
                cur.execute("""DELETE FROM meta.fix_proposals WHERE event_id IN
                               (SELECT event_id FROM meta.error_events WHERE tenant_id = %s)""", (tid,))
                cur.execute("DELETE FROM meta.error_events WHERE tenant_id = %s", (tid,))
            cur.execute("DELETE FROM meta.pipeline_runs WHERE tenant_id = %s", (tid,))
            cur.execute("DELETE FROM meta.tenants WHERE tenant_id = %s", (tid,))
        conn.commit()


# ---------------------------------------------------------------------------
# Timed onboarding (engine path — no Airflow needed)
# ---------------------------------------------------------------------------

@requires_postgres
def test_onboarding_under_five_minutes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import psycopg2  # noqa: PLC0415

    tid = f"tenant_onb_{uuid.uuid4().hex[:8]}"
    ds = date.today().isoformat()
    monkeypatch.chdir(tmp_path)              # relative data/ root == $DATA_DIR default
    monkeypatch.delenv("DATA_DIR", raising=False)
    tenants = tmp_path / "tenants"
    tenants.mkdir()
    for existing in ("tenant_a", "tenant_b", "tenant_c"):
        shutil.copy(_TENANTS / f"{existing}.json", tenants / f"{existing}.json")
    n = 50
    _cleanup_db(tid)

    try:
        t0 = time.perf_counter()

        # 1-2. Drop the new config (the ENTIRE change — no code).
        (tenants / f"{tid}.json").write_text(
            json.dumps(_new_tenant_config(tid, "data", "{{ ds }}.csv"), indent=2)
        )
        src = tmp_path / "data" / tid / "input" / f"{ds}.csv"
        src.parent.mkdir(parents=True)
        _input_frame(n).to_csv(src, index=False)

        # 3-4. onboard_tenant.py: gate + dry-run + schema + registry row.
        result = onboard(tid, tenants_dir=tenants, dsn=POSTGRES_DSN, airflow=False)
        assert result["dry_run"] is not None and result["dry_run"]["loaded"] == n

        # 5. Auto-discovery: the DAG factory's own discovery sees the new tenant
        #    alongside the existing fleet, with no errors.
        valid, errors = discover_tenant_configs(tenants)
        assert errors == {}
        assert tid in {c["tenant_id"] for c, _ in valid}

        # First run: exactly what dags/tenant_dag_factory._run_etl_task does.
        cfg = load_tenant_config(tenants / f"{tid}.json")
        cfg["pipeline"]["load"]["conn_str"] = POSTGRES_DSN  # ← Airflow Connection resolution
        metrics = ETLEngine(cfg, run_ctx={"ds": ds, "dag_run_id": f"onboarding-{tid}"}).run()

        elapsed = time.perf_counter() - t0
        print(f"\n[onboarding] {tid}: config -> first successful run in {elapsed:.2f}s "
              f"(budget {TIME_BUDGET_S:.0f}s)")

        assert metrics["loaded"] == n
        with psycopg2.connect(POSTGRES_DSN) as conn:
            with conn.cursor() as cur:
                cur.execute(f'SELECT COUNT(*), COUNT(DISTINCT tenant_id), MIN(tenant_id) FROM {tid}."records"')
                count, tags, tag = cur.fetchone()
                cur.execute("SELECT status FROM meta.pipeline_runs WHERE tenant_id = %s", (tid,))
                statuses = [r[0] for r in cur.fetchall()]
                cur.execute("SELECT schedule, auto_fix FROM meta.tenants WHERE tenant_id = %s", (tid,))
                registry = cur.fetchone()
        assert (count, tags, tag) == (n, 1, tid)       # rows landed, tagged, own schema only
        assert statuses == ["success"]
        assert registry is not None and registry[1]["enabled"] is True
        assert elapsed < TIME_BUDGET_S
    finally:
        _cleanup_db(tid)


# ---------------------------------------------------------------------------
# Fail fast: misconfiguration is rejected before anything is created
# ---------------------------------------------------------------------------

def _drop(tmp_path: Path, cfg: dict) -> Path:
    tenants = tmp_path / "tenants"
    tenants.mkdir(exist_ok=True)
    (tenants / f"{cfg['tenant_id']}.json").write_text(json.dumps(cfg))
    return tenants


@pytest.mark.parametrize(("mutate", "needle"), [
    (lambda c: c["pipeline"]["transform"].append({"op": "no_such_op"}), "schema invalid"),
    (lambda c: c["pipeline"]["load"].update(table="tenant_a.records"), "tenant scope"),
    (lambda c: c["resources"].update(pool="tenant_a_pool"), "tenant scope"),
])
def test_onboarding_fails_fast_on_bad_config(tmp_path: Path, mutate, needle: str) -> None:
    cfg = _new_tenant_config("tenant_onb_bad", "data", "{{ ds }}.csv")
    mutate(cfg)
    tenants = _drop(tmp_path, cfg)
    t0 = time.perf_counter()
    with pytest.raises(OnboardingError, match=needle):
        # dsn points nowhere: reaching the DB step at all would be a failure
        onboard("tenant_onb_bad", tenants_dir=tenants, dsn="postgresql://x@127.0.0.1:1/x",
                airflow=False)
    assert time.perf_counter() - t0 < 5.0


def test_onboarding_fails_fast_on_dry_run(tmp_path: Path) -> None:
    cfg = _new_tenant_config("tenant_onb_bad", "data", "{{ ds }}.csv")
    cfg["pipeline"]["transform"] = [{"op": "cast", "columns": {"amt": "float"}}]
    tenants = _drop(tmp_path, cfg)
    sample = tmp_path / "sample.csv"
    sample.write_text("e-mail,amt\na@x.com,not-a-number\n")
    with pytest.raises(OnboardingError, match="dry-run failed"):
        onboard("tenant_onb_bad", tenants_dir=tenants, sample=sample,
                dsn="postgresql://x@127.0.0.1:1/x", airflow=False)


# ---------------------------------------------------------------------------
# Literal §12.3 against the live docker-compose stack (opt-in)
# ---------------------------------------------------------------------------

_LIVE = os.environ.get("ONBOARDING_LIVE_AIRFLOW") == "1"
_API = os.environ.get("AIRFLOW_API_URL", "http://localhost:8080/api/v1")
_AUTH = (os.environ.get("AIRFLOW_API_USER", "admin"), os.environ.get("AIRFLOW_API_PASS", "admin"))


@pytest.mark.skipif(not _LIVE, reason="set ONBOARDING_LIVE_AIRFLOW=1 with docker-compose up")
@requires_postgres
def test_onboarding_live_airflow(monkeypatch: pytest.MonkeyPatch) -> None:
    import requests  # noqa: PLC0415

    tid = f"tenant_onb_{uuid.uuid4().hex[:8]}"
    dag_id = f"pipeline_{tid}"
    config_path = _TENANTS / f"{tid}.json"           # mounted at /opt/airflow/tenants
    data_dir = _REPO / "data" / tid                  # mounted at /data/<tid>
    monkeypatch.setenv("DATA_DIR", str(_REPO / "data"))
    monkeypatch.setenv("AIRFLOW_API_URL", _API)
    n = 50

    def api(method: str, path: str, **kw):
        return requests.request(method, f"{_API}{path}", auth=_AUTH, timeout=10, **kw)

    assert api("GET", "/health").status_code == 200, f"Airflow API not reachable at {_API}"
    try:
        t0 = time.perf_counter()

        # Drop config + input. A ds-independent input path means whichever run
        # the scheduler creates first has data to read.
        (data_dir / "input").mkdir(parents=True, exist_ok=True)
        _input_frame(n).to_csv(data_dir / "input" / "latest.csv", index=False)
        config_path.write_text(json.dumps(_new_tenant_config(tid, "/data", "latest.csv"), indent=2))

        import scripts.onboard_tenant as ob  # noqa: PLC0415

        monkeypatch.setattr(ob, "_AIRFLOW_API", _API)
        result = onboard(tid, dsn=POSTGRES_DSN, airflow=True)
        assert result["airflow_registered"], "pool/connection registration failed"

        # Factory picks the file up on its next parse; then unpause → first run.
        deadline = t0 + TIME_BUDGET_S
        while api("GET", f"/dags/{dag_id}").status_code != 200:
            assert time.perf_counter() < deadline, "DAG never appeared"
            time.sleep(3)
        api("PATCH", f"/dags/{dag_id}", json={"is_paused": False}).raise_for_status()

        state = None
        while state != "success":
            assert time.perf_counter() < deadline, f"no successful run within budget (last={state})"
            runs = api("GET", f"/dags/{dag_id}/dagRuns").json().get("dag_runs", [])
            states = {r["state"] for r in runs}
            assert "failed" not in states, f"first run failed: {runs}"
            state = "success" if "success" in states else (runs[0]["state"] if runs else None)
            time.sleep(3)

        elapsed = time.perf_counter() - t0
        print(f"\n[onboarding-live] {tid}: config drop -> first successful DAG run in "
              f"{elapsed:.1f}s (budget {TIME_BUDGET_S:.0f}s)")
        assert elapsed < TIME_BUDGET_S
    finally:
        api("PATCH", f"/dags/{dag_id}", json={"is_paused": True})
        config_path.unlink(missing_ok=True)
        api("DELETE", f"/dags/{dag_id}")
        api("DELETE", f"/pools/{tid}_pool")
        api("DELETE", f"/connections/{tid}_db")
        shutil.rmtree(data_dir, ignore_errors=True)
        _cleanup_db(tid)
