# CLAUDE.md

Project memory for **Agentic Multi-Tenant Data Pipeline System**.
Full design lives in `docs/architecture.md` — **read the section relevant to the current phase before coding.** This file holds the rules that must hold in *every* session.

---

## What this is (one paragraph)

A single platform that runs isolated, **config-driven** ETL pipelines for many tenants on Apache Airflow, plus an **agentic AI layer** that watches failures, classifies them (scikit-learn), diagnoses them (LLM), and proposes **validated** fixes. Adding a tenant = dropping one JSON file. The AI never executes code — it only proposes config patches that pass validation before they can be applied.

---

## 🔒 NON-NEGOTIABLE INVARIANTS (never violate these)

These define the project's value. Breaking any one is a regression even if tests pass.

1. **Tenant isolation is absolute.** Every tenant gets its own Airflow DAG, its own pool, its own Postgres schema (`tenant_x.*`), its own connection/credentials, and its own storage prefix (`/data/tenant_x/...`). Every data row also carries a `tenant_id` column. **No query may read or write across tenant schemas.** Shared state between tenants is a bug.

2. **The AI layer is sandboxed by design.** The agent may ONLY emit a declarative **config patch** (JSON-Merge-Patch). It must **never** generate or run arbitrary Python/SQL against production. Every proposed patch MUST pass *both* (a) JSON-Schema validation and (b) a sandbox dry-run on a small data sample before it can be applied. A patch auto-applies **only if all of**: `fix_type == "CONFIG_PATCH"` AND validation passed AND the tenant opted in (`auto_fix.enabled`) AND `fix_type ∈ auto_fix.allowed_fix_types` AND `confidence >= auto_fix.min_confidence`. Otherwise → **escalate to the human queue** with the diagnosis attached. Auto-applied changes are versioned and reversible.

3. **Config-driven, zero-code onboarding.** Adding or changing a tenant must require **no code change** — only a JSON file in `tenants/`. Every config is validated against the JSON Schema (`config/schema.py`) **at load time** so misconfiguration fails fast, never mid-run.

4. **Secrets never touch the repo.** No hardcoded credentials. Use env vars / Airflow Connections. `.env` is gitignored; only `.env.example` is committed.

5. **The ETL engine stays Airflow-independent.** Nothing in `etl_engine/` may import Airflow. It is pure, unit-testable Python driven by a config dict.

6. **All LLM access goes through `agents/llm.py`.** No direct `openai`/`groq` imports anywhere else. Provider is chosen by the `LLM_PROVIDER` env var (`groq` or `openai`).

7. **Every phase ends green.** The full `pytest` suite passes AND the current phase's acceptance test passes before committing.

---

## Tech stack (pin these)

- Python **3.11**
- Apache **Airflow 2.9+** with **CeleryExecutor** + **Redis** broker (LocalExecutor acceptable only for a quick single-node demo)
- **PostgreSQL** (per-tenant data schemas + a shared `meta` schema)
- **pandas** for transforms; **scikit-learn** for the error classifier (TF-IDF + LogisticRegression)
- LLM via OpenAI **or** Groq, selected at runtime through `agents/llm.py`
- **Docker + docker-compose** for the whole stack
- **JSON Schema** for config validation; **Faker** for synthetic data

---

## Repo layout (target)

```
tenants/*.json          ← the ENTIRE onboarding surface (one file per tenant)
config/                 ← schema.py (JSON Schema + validator), scope.py (tenant scope + agent patch surface), loader.py (load-time gate), patch.py (merge-patch + versioning)
etl_engine/             ← Airflow-INDEPENDENT: engine, extractors, transformers (registry), validators, loaders
dags/tenant_dag_factory.py   ← generates one DAG per tenant from tenants/*.json
agents/                 ← callbacks, classifier, diagnoser, validator, router, sandbox, llm, store
ml/                     ← make_dataset.py, train.py, error_model.pkl
scripts/                ← gen_synthetic_data.py, onboard_tenant.py
tests/                  ← test_etl_engine, test_isolation, test_onboarding_time, test_classifier, test_config_scope, test_agent
docs/architecture.md    ← full design document (source of truth for details)
```

---

## Conventions

- **Type hints everywhere**; small, focused modules; functions over clever abstractions.
- **Transform ops use the registry pattern** (`@op("name")` in `etl_engine/transformers.py`). Adding an op = one registered function **plus a unit test**. Never add a giant if/elif chain.
- **LLM returns JSON only.** Always parse defensively (strip code fences, `json.loads` in a try/except). Never `eval`.
- **The classifier routes; the LLM explains.** Don't merge these responsibilities.
- **Tests live in `tests/` and use pytest.** Each phase has an acceptance test named in its DoD.
- **Commit at the end of each phase** with a conventional-commit message (e.g. `feat(etl): config-driven engine with registry transforms`). Keep commits scoped to the phase.
- Prefer editing existing files over creating parallel ones; keep the layout above.

---

## Commands

```bash
docker-compose up -d                         # bring up postgres + redis + airflow
docker-compose up -d --scale airflow-worker=3 # run tenants in parallel across 3 Celery workers
docker-compose down -v                       # tear everything down (incl. volumes)
pytest -q                                     # full test suite
pytest tests/test_isolation.py -q             # chaos/isolation proof (fail one tenant, others survive)
pytest tests/test_throughput.py -q            # per-run metrics + concurrent throughput mechanism
pytest tests/test_classifier.py -q            # asserts held-out accuracy >= 0.85
pytest tests/test_onboarding_time.py -q       # timed onboarding < 5 min (+ ONBOARDING_LIVE_AIRFLOW=1 for live stack)
pytest tests/test_config_scope.py -q          # tenant scope, agent patch surface, broken-file containment
python scripts/gen_synthetic_data.py --days 1 # Faker data sized to exceed 50K rows/day (20k/15k/20k)
python scripts/init_meta_db.py                # apply meta.* schema to a live DB (idempotent)
python scripts/run_simulated_day.py           # generate + run all tenants concurrently, print throughput
python scripts/report_throughput.py           # SUM(rows_loaded) over last day from meta.pipeline_runs
python scripts/rollup_metrics.py               # nightly rollup → meta.daily_metrics (per-tenant + _ALL_)
python scripts/mttr_report.py                  # manual baseline vs agent-assisted MTTR (% reduction)
python scripts/demo.py                         # 60-90s demo: happy → break → agent auto-fix → isolation
python scripts/onboard_tenant.py <tenant_id>  # gate + dry-run + schema/registry/pool/connection (idempotent)
python ml/make_dataset.py && python ml/train.py  # build + evaluate the error classifier
```

(If a command doesn't exist yet, it belongs to a later phase — create it there, not early.)

---

## Build phases (update the status as you go)

Detail + Definition-of-Done for each is in `docs/architecture.md §11` and the test plan in `§12`.

- [x] **Phase 0** — Scaffold + docker-compose (postgres, redis); empty pytest runs
- [x] **Phase 1** — ETL engine standalone (registry transforms), runs a config CLI→Postgres, no Airflow
- [x] **Phase 2** — Airflow up; one hand-wired DAG runs the engine on a schedule
- [x] **Phase 3** — Dynamic DAG factory + per-tenant pools/schemas/connections; `test_isolation.py` green
- [x] **Phase 4** — Synthetic data + concurrency; `meta.pipeline_runs` shows ≥ 50K rows/day (measured: 55,010/day, max 3 concurrent)
- [x] **Phase 5** — Error dataset + classifier; `test_classifier.py` asserts ≥ 0.85 (399-row dataset, held-out accuracy 1.00)
- [x] **Phase 6** — Agentic layer (callback → classify → diagnose → validate → route); broken run yields a persisted, validated fix_proposal; auto-apply + escalate both proven; provider-import guard green
- [x] **Phase 7** — Metrics/MTTR + README + demo polish (meta.daily_metrics rollup + DAG; mttr_report; README; scripts/demo.py)
- [x] **Post-audit hardening** — agent patch surface (`config/scope.AGENT_PATCHABLE`); load-time tenant-scope gate in DAG factory/task/onboarding (bad file skipped, not fatal); loader refuses cross-schema writes + foreign `tenant_id` rows; §16 auto-fix loop cap (`auto_fix.max_attempts`, via `dag_run.conf`); onboarding dry-run + `test_onboarding_time.py` (live Airflow: ~32 s to first success); compose fixes (admin user actually created, basic-auth REST, `AIRFLOW_WEB_PORT`, `DATA_DIR=/data`); removed duplicate Phase 2 `pipeline_tenant_a` DAG

**When unsure about a design choice, follow `docs/architecture.md`; if it's silent, prefer the option that best preserves the invariants above.**
