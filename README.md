# Agentic Multi-Tenant Data Pipeline System

A single platform that runs **isolated, config-driven ETL pipelines** for many tenants on
Apache Airflow, plus an **agentic AI layer** that watches failures, classifies them
(scikit-learn), diagnoses them (LLM), and proposes **validated** config fixes.

> **Adding a tenant = dropping one JSON file.** The AI never executes code — it only
> proposes config patches that pass JSON-Schema validation **and** a sandbox dry-run
> before they can be applied.

Full design: **[`docs/architecture.md`](docs/architecture.md)** (source of truth).

---

## What it does

- **Multi-tenant, isolated by construction** — one Airflow DAG, pool, Postgres schema,
  connection, and storage prefix per tenant; every row also carries a `tenant_id`.
  No query crosses tenant schemas.
- **Config-driven, zero-code onboarding** — a tenant is one validated JSON file in
  `tenants/`. Misconfiguration fails fast at load time.
- **Config-driven ETL engine** — `Extract → Transform (registry ops) → Validate → Load`,
  pure Python, Airflow-independent, unit-tested.
- **Agentic self-healing (safe)** — on failure: `classify → diagnose → validate → route`.
  A fix auto-applies **only** if it is a `CONFIG_PATCH`, passes schema + dry-run, the
  tenant opted in, the type is allow-listed, and confidence ≥ the tenant's floor.
  Otherwise it escalates to a human queue **with the diagnosis already written**.

```
tenants/*.json ─▶ Config Loader/Validator ─▶ Dynamic DAG Factory ─▶ Airflow (Celery)
                                                                        │ per-tenant DAG/pool/schema
                                                                        ▼
                         Extract ─▶ Transform ─▶ Validate ─▶ Load ─▶ Postgres + meta.*
                                                                        │ on_failure_callback
                                                                        ▼
                   classify (sklearn) ─▶ diagnose (LLM) ─▶ validate (schema+dry-run) ─▶ route
                                                                        │
                                                        auto-apply (versioned) OR escalate
```

See the full diagram + component deep-dive in [`docs/architecture.md` §4](docs/architecture.md).

---

## Quick start (one command)

```bash
cp .env.example .env            # add GROQ_API_KEY or OPENAI_API_KEY for live diagnosis
docker-compose up -d            # postgres + redis + airflow (scheduler/web/worker)
```

Airflow UI: http://localhost:8080 (admin / admin). If 8080 is taken on your machine:
`AIRFLOW_WEB_PORT=8090 docker-compose up -d` and `AIRFLOW_API_URL=http://localhost:8090/api/v1`
for the scripts. Run tenants in parallel across workers:

```bash
docker-compose up -d --scale airflow-worker=3
docker-compose down -v          # tear down (incl. volumes)
```

### Fast local demo (no Airflow build)

```bash
docker-compose up -d postgres              # just the DB
python scripts/init_meta_db.py             # apply meta.* schema (idempotent)
python scripts/demo.py                      # 4-beat: happy → break → agent auto-fix → isolation
```

---

## Onboard a tenant (< 5 min, no code)

```bash
cp tenants/tenant_a.json tenants/tenant_d.json     # 1. copy
# 2. edit id, source path, transform ops, load target
python scripts/onboard_tenant.py tenant_d          # 3. validate + dry-run + schema/registry/pool/connection (idempotent)
# 4. Airflow auto-discovers the new config → DAG `pipeline_tenant_d` appears
```

Onboarding is fast *because* step 3 fails fast before anything ships: JSON Schema,
**tenant scope** (pool `tenant_d_pool`, connection `tenant_d_db`, table `tenant_d.*`,
paths under `/data/tenant_d/`, no inline credentials), file name == `tenant_id`, then a
sandbox dry-run on a sample (`--sample x.csv`, else newest `$DATA_DIR/tenant_d/input/*.csv`).
The DAG factory applies the same gate on every parse: a broken tenant file is logged and
skipped, never taking the other tenants' DAGs down with it.

Timed proof (§12.3): `pytest tests/test_onboarding_time.py -q` (engine path, ~1 s) and the
literal version against the live stack — config drop → first successful DAG run, measured
~32 s against a 300 s budget:

```bash
ONBOARDING_LIVE_AIRFLOW=1 pytest tests/test_onboarding_time.py -q -s
```

---

## Measure the impact

```bash
python scripts/gen_synthetic_data.py --days 1      # Faker data, ~55K rows/day across 3 tenants
python scripts/run_simulated_day.py                # run all tenants concurrently, print throughput
python scripts/report_throughput.py                # SUM(rows_loaded) last day from meta.pipeline_runs
python scripts/rollup_metrics.py                   # nightly rollup → meta.daily_metrics
python scripts/mttr_report.py                      # manual baseline vs agent-assisted MTTR (% reduction)
```

`meta.pipeline_runs` is the source of the **50K+ rows/day** number (measured, not asserted).
The `metrics_rollup` DAG runs `rollup_metrics.py` nightly.

---

## Tests

```bash
pytest -q                              # full suite
pytest tests/test_etl_engine.py -q     # engine + transforms + validators + loaders
pytest tests/test_isolation.py -q      # chaos: fail one tenant, others survive, no leakage
pytest tests/test_throughput.py -q     # per-run metrics + concurrent throughput mechanism
pytest tests/test_classifier.py -q     # held-out classifier accuracy ≥ 0.85
pytest tests/test_agent.py -q          # diagnose→validate→route; auto-apply/escalate; loop cap; provider-import guard
pytest tests/test_config_scope.py -q   # tenant scope, agent patch surface, broken-file containment, loader guards
pytest tests/test_onboarding_time.py -q  # timed onboarding (< 5 min) + fail-fast on bad configs
```

Postgres-backed tests skip automatically when no DB is reachable. Build the classifier first:

```bash
python ml/make_dataset.py && python ml/train.py    # → ml/error_model.pkl + artifacts/
```

---

## Safety model (why the AI is not reckless)

- **`agents/llm.py` is the only module that imports `openai`/`groq`** (a test enforces this).
- The agent can **only** emit a JSON-Merge-Patch. LLM output is parsed defensively
  (strip fences, `json.loads` in try/except, **never `eval`**).
- A patch may only touch `pipeline.transform`, `pipeline.validate` or
  `pipeline.extract.options`. Anything naming `tenant_id`, `resources`, `auto_fix`,
  `schedule` or a load/extract target is refused outright — the agent can't redirect
  writes to another tenant or widen its own permissions (`config/scope.py`).
- Every patch must pass **JSON-Schema validation + a sandbox dry-run** on a small sample
  before it is eligible. The dry-run reuses the real engine with source/sink rewired to
  temp files (no DB, no meta writes).
- **Auto-apply requires the full conjunction** (`CONFIG_PATCH` ∧ validated ∧
  tenant opted-in ∧ type allow-listed ∧ confidence ≥ floor); otherwise **escalate**.
- Auto-applied changes are **versioned and reversible**; the run is re-triggered, never
  silently mutated. Log text is treated as untrusted (prompt-injection aware).
- **Loop cap:** each re-trigger carries `auto_fix_attempt` in `dag_run.conf`; after
  `auto_fix.max_attempts` (default 3) chained auto-fix runs fail, the next proposal escalates.

## Isolation enforcement

Checked at load time (`config/loader.py` + `config/scope.py`) **and** again in the loader
as defense-in-depth: a Postgres load can only target `<tenant_id>.*`, and rows tagged with
another tenant's `tenant_id` abort the load. Quarantine files go to
`$DATA_DIR/<tenant_id>/quarantine` (`/data/...` in containers).

---

## Résumé claim → evidence map

| Claim | Component(s) | Proof |
|-------|--------------|-------|
| Multi-tenant pipeline, tenant-level isolation, 50K+ records/day | `etl_engine/`, `dags/tenant_dag_factory.py`, isolation model | `scripts/report_throughput.py` (measured 55K/day); `tests/test_throughput.py` |
| Concurrent execution via Airflow, zero cross-tenant interference | Celery executor, per-tenant pools/schemas | `tests/test_isolation.py` (fail B, A/C unaffected, no leakage) |
| Onboarding < 5 min, plug-and-play JSON | `config/loader.py`, `config/scope.py`, registry transforms | `tests/test_onboarding_time.py` (timed; live Airflow: ~32 s to first successful run) |
| Automated log analysis + LLM debug suggestions | `agents/callbacks.py`, `agents/diagnoser.py` | persisted `meta.fix_proposals` from a broken run (`tests/test_agent.py`) |
| Error-classification model at 85%+ accuracy | `ml/train.py`, `agents/classifier.py` | `tests/test_classifier.py` (held-out ≥ 0.85) |
| ~40% less manual debugging (MTTR) | `agents/` safe-exec, `meta.*` | `scripts/mttr_report.py` (baseline vs agent-assisted) |

---

## Repo layout

```
tenants/*.json        entire onboarding surface (one file per tenant)
config/               schema.py (JSON Schema), scope.py (tenant scope + agent patch surface),
                      loader.py (load-time gate), patch.py (merge-patch + versioning)
etl_engine/           Airflow-independent engine, extractors, transformers, validators, loaders, metrics
dags/                 tenant_dag_factory.py (one DAG/tenant), metrics_rollup_dag.py
agents/               callbacks, classifier, diagnoser, validator, router, sandbox, llm, store
ml/                   make_dataset.py, train.py, error_model.pkl
scripts/              gen_synthetic_data, run_simulated_day, report_throughput, rollup_metrics, mttr_report, onboard_tenant, demo
tests/                engine, isolation, throughput, classifier, agent, config scope, onboarding time
docs/architecture.md  full design document
```

## Stack

Python 3.11 · Apache Airflow 2.9+ (CeleryExecutor + Redis) · PostgreSQL · pandas ·
scikit-learn (TF-IDF + LogReg) · OpenAI/Groq (pluggable via `LLM_PROVIDER`) ·
Docker Compose · JSON Schema · Faker.
