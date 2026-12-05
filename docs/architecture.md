# Agentic Multi-Tenant Data Pipeline System
### Architecture, Implementation Plan & Workflow — Design Document

> **Stack:** Python 3.11 · Apache Airflow 2.9+ · LLM (OpenAI / Groq, pluggable) · scikit-learn · Docker · PostgreSQL · Redis + Celery
>
> **One-line description:** A single shared platform that runs isolated, config-driven ETL pipelines for many tenants, with an AI agent layer that reads failure logs, diagnoses root causes, and proposes validated fixes — cutting mean-time-to-recovery from ~30 minutes to under 10.

---

## 0. How to read this document

This document is organized so you can read it top-to-bottom as a narrative, or jump to a section.

- **Sections 1–3** frame *why* the system exists (summary, problem, goals).
- **Sections 4–7** describe *what* it is (architecture, components, data model).
- **Sections 8–10** describe *how it behaves* (stack, repo layout, runtime workflows).
- **Sections 11–16** describe *how to build and operate it* (phased plan, testing, deployment, observability, security, risks).
- **Section 17–18** cover *what comes next* and reference material (config schema, resume-claim evidence map, glossary).

If you are building this to back a résumé line, **Section 12 (Testing & Validation)** and **Appendix B (claim → evidence map)** are the two sections that make each claim defensible.

---

## 1. Executive summary

Traditional data pipelines fail constantly — bad input formats, missing values, schema drift, timeouts, expired credentials. When they fail, an engineer typically spends 30+ minutes reading dense logs to find the cause. This cost multiplies in a **multi-tenant** setting where one platform serves many clients, each with their own data, schedules, and failure modes.

This system addresses both halves of that problem:

1. **A multi-tenant, config-driven pipeline platform.** Each tenant is described by a single JSON file. The platform reads that file and generates a fully isolated Airflow pipeline — separate scheduling, separate compute slots, separate data schema, separate credentials. Adding a new tenant means dropping in one validated JSON file; no new code. This is what makes onboarding take **under five minutes**.

2. **An agentic AI layer that acts as a virtual junior data engineer.** It continuously watches pipeline failures, classifies each error with a lightweight ML model, asks an LLM to explain the root cause and propose a concrete fix, then routes that fix through a **validation/safe-execution layer** before anything touches production. Low-risk, high-confidence fixes can be auto-applied after passing a dry run; everything else is escalated to a human with the diagnosis already written.

The result is a platform where pipelines are cheap to add, strictly isolated from one another, and largely self-diagnosing when they break.

---

## 2. Problem statement

### 2.1 The operational reality of data pipelines

ETL pipelines are brittle at their boundaries. The transform logic is usually fine; the failures come from the *edges*:

- **Input variance** — a source file arrives with a renamed column, a new delimiter, or an encoding change.
- **Data quality** — a numeric column suddenly contains text (`"N/A"` in an `age` field), nulls appear where they are not allowed, duplicates inflate counts.
- **Schema drift** — an upstream system adds, removes, or retypes a field without warning.
- **Transient infrastructure** — database connection drops, API rate limits, timeouts.
- **Credential expiry** — a token or password rotates and the pipeline is the last to know.

### 2.2 Why multi-tenancy makes it harder

Running one pipeline is manageable. Running pipelines for dozens of tenants on shared infrastructure introduces three new hazards:

- **Interference** — one tenant's heavy or runaway job starves others of compute.
- **Data leakage** — a bug or misconfiguration lets one tenant's data reach another.
- **Operational blast radius** — a single failure or a single bad deploy can take down everyone at once.

### 2.3 Why diagnosis is the expensive part

When a pipeline fails, detecting *that* it failed is trivial — Airflow already does that. The expensive part is **diagnosis**: reading the stack trace, correlating it with the tenant's configuration and recent data, identifying the category of failure, and writing the fix. That is the 30-minute task this system automates down to a sub-10-minute, mostly-supervised loop.

---

## 3. Goals and non-goals

### 3.1 Goals

| # | Goal | Measured by |
|---|------|-------------|
| G1 | Process meaningful daily volume across tenants | 50,000+ records/day end-to-end |
| G2 | Strict tenant isolation under concurrent load | Zero cross-tenant data leakage or resource starvation in chaos tests |
| G3 | Near-zero-code onboarding | New tenant live in < 5 minutes from config drop |
| G4 | Automated failure diagnosis | LLM root-cause + fix suggestion on every failure |
| G5 | Reliable error categorization | ≥ 85% classification accuracy on held-out logs |
| G6 | Reduced manual debugging effort | ~40% reduction in mean-time-to-recovery (MTTR) |
| G7 | Safety | No AI-proposed change reaches production without validation |

### 3.2 Non-goals (explicitly out of scope for v1)

- **Real-time / streaming ETL.** This is a batch/scheduled system. Streaming is a future enhancement (§17).
- **Fully autonomous self-healing with no human in the loop.** The agent *proposes and validates*; humans retain approval for anything beyond a narrow allowlist.
- **A general-purpose data catalog or lineage tool.** Lineage is tracked only to the extent the agent needs it for diagnosis.
- **Multi-cloud abstraction.** v1 targets a single deployment environment (local Docker for the demo; one cloud in production).

---

## 4. System overview

### 4.1 High-level architecture

```
                          ┌───────────────────────────────────────────────┐
                          │              CONTROL PLANE                       │
                          │                                                  │
   tenants/*.json ──────► │   Config Loader & Validator (JSON Schema)        │
   (one file per tenant)  │            │                                     │
                          │            ▼                                     │
                          │   Dynamic DAG Factory  ──────────────────────┐   │
                          └───────────────────────────────────────────────┘   │
                                       │                                       │
                                       ▼                                       │
   ┌───────────────────────────────────────────────────────────────────┐     │
   │                      ORCHESTRATION LAYER (Airflow)                  │     │
   │                                                                     │     │
   │   Scheduler ──► generates one isolated DAG per tenant               │     │
   │                                                                     │     │
   │   ┌──────────────┐   ┌──────────────┐   ┌──────────────┐            │     │
   │   │ Tenant A DAG │   │ Tenant B DAG │   │ Tenant C DAG │  ...        │     │
   │   │  pool: a     │   │  pool: b     │   │  pool: c     │            │     │
   │   └──────┬───────┘   └──────┬───────┘   └──────┬───────┘            │     │
   │          │                  │                  │                    │     │
   │   Celery workers pull tasks; pools cap each tenant's slots          │     │
   └──────────┼──────────────────┼──────────────────┼────────────────────┘     │
              │                  │                  │                          │
              ▼                  ▼                  ▼                          │
   ┌───────────────────────────────────────────────────────────────────┐     │
   │                   JSON-DRIVEN ETL ENGINE (per task run)             │     │
   │                                                                     │     │
   │   Extract ──► Transform (op chain) ──► Validate ──► Load            │     │
   │   csv/json/   drop_nulls, cast,        schema       postgres/        │     │
   │   api/pg/s3   filter, dedupe, derive   check        parquet/csv      │     │
   └───────────────────────────────┬───────────────────────────────────┘     │
                                    │  emits run metrics + logs                │
                                    ▼                                          │
   ┌───────────────────────────────────────────────────────────────────┐     │
   │            DATA & METADATA STORES (PostgreSQL + object store)       │     │
   │                                                                     │     │
   │   • Per-tenant data schemas (tenant_a.*, tenant_b.* ...)            │     │
   │   • Metadata: tenants, pipeline_runs, error_events, fix_proposals   │     │
   │   • Training data: labeled error logs                               │     │
   └───────────────────────────────┬───────────────────────────────────┘     │
                                    │  on failure (on_failure_callback)        │
                                    ▼                                          │
   ┌───────────────────────────────────────────────────────────────────┐     │
   │                       AGENTIC AI LAYER                              │ ◄───┘
   │                                                                     │
   │   1. Capture failure context (log + tenant config + recent run)    │
   │   2. Classify error  ──► scikit-learn model (6 categories, ≥85%)   │
   │   3. Diagnose        ──► LLM (OpenAI / Groq) root cause + fix       │
   │   4. Propose fix     ──► structured JSON {cause, fix, type, conf.}  │
   │   5. Validate        ──► JSON-Schema check + sandbox dry-run        │
   │   6. Route           ──► auto-apply (narrow allowlist) OR escalate │
   └───────────────────────────────────────────────────────────────────┘
```

### 4.2 The two planes

The system separates a **control plane** (turns configuration into running pipelines) from a **data plane** (actually moves and transforms tenant data), with the **agentic layer** sitting alongside as an observer that can feed corrections back into the control plane.

- **Control plane:** config loading, validation, and dynamic DAG generation. Stateless and idempotent — re-running it from the same configs produces the same DAGs.
- **Data plane:** the ETL engine executing inside Airflow tasks, plus the data and metadata stores.
- **Agentic layer:** triggered by failures in the data plane, reads from the metadata store, and proposes changes that — once validated — are written back as configuration the control plane consumes.

This separation is what makes the system safe: the AI never executes arbitrary code against production. The most it can do is propose a *configuration change*, which then flows through the same validated path as a human-authored change.

---

## 5. Core concepts and terminology

- **Tenant** — an isolated logical customer of the platform. Identified by a `tenant_id`. Owns a config, a data schema, a set of credentials, and an Airflow pool.
- **Pipeline config** — the single JSON file that fully describes a tenant's pipeline: source, transform steps, destination, schedule, and resource limits.
- **ETL engine** — the runtime that reads a config and executes Extract → Transform → Validate → Load. Pure Python, independent of Airflow.
- **DAG** — Airflow's unit of orchestration. Here, exactly one DAG is generated per tenant.
- **Pool** — an Airflow mechanism that caps how many task slots a group of tasks may occupy concurrently. Used here as a per-tenant resource fence.
- **Agent loop** — the monitor → classify → diagnose → propose → validate → route cycle that runs on every failure.
- **Fix proposal** — a structured object the agent produces: the diagnosed root cause, a concrete fix, the fix *type*, and a confidence score.
- **Safe-execution / validation layer** — the gate every proposed fix passes through before it can affect production.

---

## 6. Component deep-dive

### 6.1 Tenant configuration layer

Everything in the platform is driven by per-tenant JSON. A config is intentionally declarative — it says *what* should happen, never *how*, so that onboarding never requires writing pipeline code.

A representative config:

```json
{
  "tenant_id": "tenant_a",
  "display_name": "Acme Retail",
  "schedule": "@hourly",
  "resources": {
    "pool": "tenant_a_pool",
    "pool_slots": 2,
    "max_active_runs": 1,
    "priority_weight": 5
  },
  "auto_fix": {
    "enabled": true,
    "allowed_fix_types": ["CONFIG_PATCH"],
    "min_confidence": 0.85
  },
  "pipeline": {
    "extract": {
      "type": "csv",
      "path": "/data/tenant_a/input/{{ ds }}.csv",
      "options": { "delimiter": ",", "encoding": "utf-8" }
    },
    "transform": [
      { "op": "rename",     "map": { "e-mail": "email", "amt": "amount" } },
      { "op": "cast",       "columns": { "amount": "float", "age": "int" } },
      { "op": "drop_nulls", "columns": ["email"] },
      { "op": "filter",     "expr": "amount > 0" },
      { "op": "dedupe",     "keys": ["email", "order_id"] },
      { "op": "derive",     "column": "order_month", "expr": "order_date.str[:7]" }
    ],
    "validate": {
      "schema": {
        "email":  { "type": "string", "required": true },
        "amount": { "type": "float",  "min": 0 },
        "age":    { "type": "int",    "min": 0, "max": 120 }
      },
      "on_violation": "quarantine"
    },
    "load": {
      "type": "postgres",
      "conn_id": "tenant_a_db",
      "table": "tenant_a.records",
      "mode": "append"
    }
  }
}
```

**Key design decisions in the config layer:**

- **One file, one tenant, one source of truth.** Schedule, resources, transform logic, and isolation are all in the same place. Reviewing a tenant means reading one file.
- **The config is validated against a JSON Schema** (Appendix A) the moment it is loaded. A malformed config fails *at load time* with a precise error, not three steps into a production run. This fail-fast property is a large part of why onboarding is fast and safe — you cannot accidentally ship a half-broken tenant.
- **`auto_fix` is per-tenant and conservative by default.** A tenant opts in to auto-remediation, names exactly which fix types are eligible, and sets a confidence floor. A tenant that opts out gets diagnosis-only behavior.
- **Templating** (`{{ ds }}`) lets a single config address date-partitioned inputs without per-run editing.

### 6.2 JSON-driven ETL engine

The engine is the data plane's workhorse and is deliberately **decoupled from Airflow** — it is plain Python that takes a config dict and runs. This means you can unit-test it, run it from the CLI, and reason about it without standing up the whole orchestration stack.

It uses a **registry pattern**: each transform operation is a registered function keyed by its `op` name. Adding a new capability is a matter of registering one function — this is the literal mechanism behind "plug-and-play configuration."

```python
# etl_engine/engine.py
from etl_engine import extractors, transformers, loaders, validators

class ETLEngine:
    def __init__(self, config: dict, run_ctx: dict | None = None):
        self.config = config["pipeline"]
        self.tenant_id = config["tenant_id"]
        self.run_ctx = run_ctx or {}
        self.metrics = {"extracted": 0, "loaded": 0, "quarantined": 0}

    def run(self) -> dict:
        df = extractors.extract(self.config["extract"], self.run_ctx)
        self.metrics["extracted"] = len(df)

        for step in self.config["transform"]:
            df = transformers.apply(df, step)          # registry dispatch

        if "validate" in self.config:
            df, bad = validators.check(df, self.config["validate"])
            self.metrics["quarantined"] = len(bad)
            if len(bad):
                loaders.quarantine(bad, self.tenant_id, self.run_ctx)

        loaders.load(df, self.config["load"], self.tenant_id)
        self.metrics["loaded"] = len(df)
        return self.metrics
```

```python
# etl_engine/transformers.py  (registry pattern)
_REGISTRY = {}

def op(name):
    def deco(fn):
        _REGISTRY[name] = fn
        return fn
    return deco

def apply(df, step):
    name = step["op"]
    if name not in _REGISTRY:
        raise ValueError(f"Unknown transform op: {name}")
    return _REGISTRY[name](df, step)

@op("drop_nulls")
def _drop_nulls(df, step):
    return df.dropna(subset=step["columns"])

@op("rename")
def _rename(df, step):
    return df.rename(columns=step["map"])

@op("cast")
def _cast(df, step):
    for col, dtype in step["columns"].items():
        df[col] = df[col].astype(dtype)   # surfaces type errors here, by design
    return df

@op("filter")
def _filter(df, step):
    return df.query(step["expr"])

@op("dedupe")
def _dedupe(df, step):
    return df.drop_duplicates(subset=step["keys"])

@op("derive")
def _derive(df, step):
    df[step["column"]] = df.eval(step["expr"])
    return df
```

**Supported building blocks (v1):**

| Stage | Types / ops |
|-------|-------------|
| Extract | `csv`, `json`, `postgres`, `api` (with auth), `s3` / object store |
| Transform | `rename`, `cast`, `drop_nulls`, `fillna`, `filter`, `dedupe`, `derive`, `map_values` |
| Validate | typed schema check with `quarantine` or `fail` on violation |
| Load | `postgres`, `csv`, `parquet` |

The engine returns a metrics dict (`extracted`, `loaded`, `quarantined`) that Airflow persists into the `pipeline_runs` metadata table — this is where the "50K+ records/day" number is *measured*, not asserted.

### 6.3 Orchestration layer (Apache Airflow)

Airflow is responsible for *scheduling*, *concurrency*, *retries*, and *failure callbacks*. The crucial trick is that DAGs are **generated dynamically** from the tenant configs rather than written by hand.

```python
# dags/tenant_dag_factory.py
import glob, json
from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from etl_engine.engine import ETLEngine
from agents.callbacks import on_failure_agent   # wires in the AI layer

CONFIG_GLOB = "/opt/airflow/tenants/*.json"

def _build_dag(cfg: dict) -> DAG:
    tid = cfg["tenant_id"]
    res = cfg["resources"]

    dag = DAG(
        dag_id=f"pipeline_{tid}",
        schedule=cfg["schedule"],
        start_date=datetime(2024, 1, 1),
        catchup=False,
        max_active_runs=res["max_active_runs"],   # tenant cannot pile up runs
        default_args={
            "retries": 2,
            "on_failure_callback": on_failure_agent,  # <-- agent entry point
        },
        tags=[tid, "etl"],
    )

    with dag:
        PythonOperator(
            task_id="run_etl",
            python_callable=lambda c=cfg, **ctx: ETLEngine(
                c, run_ctx=ctx
            ).run(),
            pool=res["pool"],                         # per-tenant slot fence
            priority_weight=res.get("priority_weight", 1),
        )
    return dag

for path in glob.glob(CONFIG_GLOB):
    cfg = json.load(open(path))
    globals()[f"dag_{cfg['tenant_id']}"] = _build_dag(cfg)
```

**Why this design:**

- **Dynamic generation** means the *number of pipelines scales with the number of config files*, with zero additional code. This is the engine behind sub-5-minute onboarding.
- **`max_active_runs=1`** (per tenant) prevents a slow tenant from overlapping its own runs and snowballing.
- **`on_failure_callback`** is the single, clean hook where the entire agentic layer attaches. Orchestration and intelligence stay decoupled.
- **Executor:** the **Celery executor with a Redis broker** distributes tasks across worker processes so multiple tenants genuinely run *in parallel*, not just interleaved on one worker. (For a lighter local demo, the `LocalExecutor` also works; Celery is what backs the "concurrent under load" claim.)

### 6.4 Multi-tenancy and isolation model

Isolation is not a single feature — it is enforced at **five independent layers** so that a failure of any one layer does not cause a cross-tenant incident.

| Layer | Mechanism | What it prevents |
|-------|-----------|------------------|
| **Logical** | One dynamically generated DAG per tenant | One tenant's pipeline definition cannot reference another's tasks |
| **Resource** | Per-tenant Airflow **pool** with capped `pool_slots` + `priority_weight` | A heavy or runaway tenant starving others of worker slots |
| **Data** | **Schema-per-tenant** in Postgres (`tenant_a.*`), plus a `tenant_id` column on every row as defense-in-depth | One tenant reading/writing another's tables |
| **Credentials** | Per-tenant Airflow **Connections** (`tenant_a_db`), never shared | Credential reuse leaking access across tenants |
| **Storage** | Tenant-prefixed paths (`/data/{tenant_id}/...`) | One tenant's task touching another's files |

**Enforcement.** These layers are checked, not just conventional. `config/loader.py` runs a load-time gate on every tenant file (DAG-factory parse, task start, onboarding): JSON Schema, then `config/scope.py` — pool must be `<tenant_id>_pool`, connection `<tenant_id>_db`, Postgres tables `<tenant_id>.<name>`, file paths under `/data/<tenant_id>/`, no inline `conn_str`, and the file name must equal `tenant_id`. Postgres sources name a `table` rather than free-form SQL, because cross-schema reads in arbitrary SQL cannot be ruled out statically. Discovery validates each file independently, so one broken tenant file is logged and skipped instead of failing the factory module for everyone. The loader repeats the data-layer check as defense-in-depth: it refuses to write outside `<tenant_id>.*` and refuses rows tagged with a different `tenant_id`.

**Failure isolation** is the property that ties these together: because each tenant has its own DAG, its own pool, and its own data schema, a failure (even a crash, even bad data, even an exhausted retry budget) is *contained* to that tenant's DAG run. Airflow continues scheduling and running every other tenant's DAG normally. This is exactly the property §12.2 tests by deliberately failing one tenant mid-run and asserting the others complete untouched.

> **Production note.** For stronger isolation than a shared scheduler can give, the same config-driven model maps cleanly onto *per-tenant worker queues* (Celery queues) or even *namespace-per-tenant* on Kubernetes. v1 uses pools because they deliver the isolation guarantee the claims require with far less operational weight.

### 6.5 Agentic AI layer

This is the "virtual junior data engineer." It does **not** answer questions on demand like a chatbot; it *acts on an environment* — watching for failures, reasoning about them, and proposing concrete actions, with a safety gate in front of anything that would change production.

#### 6.5.1 The agent loop

```
   FAILURE in a tenant task
            │
            ▼
   ┌─────────────────────┐
   │ 1. CAPTURE CONTEXT  │  log text + tenant config + last run metrics
   └──────────┬──────────┘
              ▼
   ┌─────────────────────┐
   │ 2. CLASSIFY (ML)    │  scikit-learn → one of 6 error categories
   └──────────┬──────────┘     (fast, deterministic, cheap)
              ▼
   ┌─────────────────────┐
   │ 3. DIAGNOSE (LLM)   │  OpenAI/Groq → root cause + concrete fix
   └──────────┬──────────┘     (category is fed in as a hint)
              ▼
   ┌─────────────────────┐
   │ 4. PROPOSE (struct) │  JSON: {category, root_cause, fix, fix_type, confidence}
   └──────────┬──────────┘
              ▼
   ┌─────────────────────┐
   │ 5. VALIDATE         │  JSON-Schema check  +  sandbox dry-run on sample data
   └──────────┬──────────┘
              ▼
   ┌─────────────────────┐
   │ 6. ROUTE            │  auto-apply (allowlist + confidence + passed validation)
   └─────────────────────┘     OR escalate to human review queue (with diagnosis attached)
```

The division of labor between steps 2 and 3 is deliberate: **the ML model routes, the LLM explains.** Classification is fast, cheap, deterministic, and trainable to a measurable accuracy; it gives the LLM a strong prior ("this is a `schema_mismatch`") and lets the system reason about *categories* of failure over time (dashboards, trends, per-tenant error profiles). The LLM then does the open-ended work of writing the actual root cause and fix.

#### 6.5.2 Log aggregation & monitoring

Airflow's `on_failure_callback` fires the moment a task fails and hands the agent a context object containing the task instance, the exception, and a pointer to the log. The callback assembles the **diagnosis context**:

```python
# agents/callbacks.py
from agents.classifier import classify
from agents.diagnoser import diagnose
from agents.validator import validate_fix
from agents.router import route
from agents.store import record_error_event, read_tenant_config, last_run_metrics

def on_failure_agent(context):
    ti = context["task_instance"]
    tenant_id = ti.dag_id.removeprefix("pipeline_")

    diag_ctx = {
        "tenant_id": tenant_id,
        "task_id": ti.task_id,
        "log_excerpt": _read_log_tail(ti, max_chars=4000),
        "exception": str(context.get("exception")),
        "config": read_tenant_config(tenant_id),
        "recent_metrics": last_run_metrics(tenant_id),
    }

    category = classify(diag_ctx)                 # step 2
    proposal = diagnose(diag_ctx, category)       # steps 3–4
    verdict  = validate_fix(proposal, diag_ctx)   # step 5
    route(proposal, verdict, diag_ctx)            # step 6
    record_error_event(diag_ctx, category, proposal, verdict)
```

Every failure becomes a durable `error_event` row, which doubles as **future training data** for the classifier — the system gets better at categorization the more it runs.

#### 6.5.3 Error classification (ML)

A deliberately lightweight model: **TF-IDF features + Logistic Regression**. This is the honest, defensible choice for log-line classification — it trains in seconds, runs in milliseconds, needs no GPU, and realistically reaches **85%+ accuracy** on categorized logs.

```python
# ml/train.py
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import Pipeline
from sklearn.model_selection import train_test_split
from sklearn.metrics import classification_report
import joblib

CATEGORIES = [
    "connection_error",   # DB/API unreachable, dropped connection
    "schema_mismatch",    # missing/renamed/retyped column
    "null_violation",     # nulls where not allowed
    "timeout",            # task/query exceeded time budget
    "auth_failure",       # expired/invalid credentials
    "data_quality",       # bad values, parse failures, out-of-range
]

def train(X, y):
    Xtr, Xte, ytr, yte = train_test_split(
        X, y, test_size=0.2, stratify=y, random_state=42
    )
    clf = Pipeline([
        ("tfidf", TfidfVectorizer(max_features=5000, ngram_range=(1, 2))),
        ("lr",    LogisticRegression(max_iter=1000, class_weight="balanced")),
    ])
    clf.fit(Xtr, ytr)
    print(classification_report(yte, clf.predict(Xte)))  # report the 85%+ here
    joblib.dump(clf, "ml/error_model.pkl")
    return clf
```

**Why this model, not a deep one:** the inputs are short, highly patterned strings (stack traces and error messages) where specific tokens (`OperationalError`, `NotNullViolation`, `could not convert string to float`) are extremely predictive. TF-IDF + linear model captures that directly, is interpretable (you can inspect which tokens drive each class), and is trivial to retrain as new labeled `error_event` rows accumulate. Putting "trained an error-classification model at 85%+ accuracy" on a résumé is fully honest with this approach.

#### 6.5.4 LLM diagnosis

The LLM receives the log excerpt, the tenant config, the recent run metrics, and the predicted category, and is asked to return **structured JSON** — not prose — so the rest of the pipeline can act on it programmatically.

```python
# agents/diagnoser.py
import json
from agents.llm import chat   # provider-agnostic client (Appendix C)

SYSTEM = """You are a senior data-pipeline reliability engineer.
You are given a failure log, the tenant's pipeline config, recent run metrics,
and a predicted error category. Diagnose the ROOT CAUSE and propose ONE concrete fix.

Return ONLY valid JSON, no prose, with exactly these fields:
{
  "root_cause": "<one sentence>",
  "fix": "<concrete fix; if it is a config change, give the exact JSON patch>",
  "fix_type": "CONFIG_PATCH | DATA_FIX | CODE_CHANGE | INFRA",
  "config_patch": <JSON-Merge-Patch object, or null>,
  "confidence": <float 0..1>
}"""

def diagnose(ctx: dict, category: str) -> dict:
    user = json.dumps({
        "predicted_category": category,
        "exception": ctx["exception"],
        "log_excerpt": ctx["log_excerpt"][:4000],
        "config": ctx["config"]["pipeline"],
        "recent_metrics": ctx["recent_metrics"],
    })
    raw = chat(system=SYSTEM, user=user, temperature=0.2)
    return json.loads(_strip_fences(raw))
```

The **`fix_type`** field is the linchpin of safety (next section). It forces the model to declare what *kind* of change it is recommending, which determines whether the change is even eligible for automation.

#### 6.5.5 Fix proposal (structured output)

A proposal is a structured object, persisted to `fix_proposals`:

```json
{
  "root_cause": "The 'age' column contains the literal string 'N/A', so the cast to int fails.",
  "fix": "Coerce non-numeric values to null before casting age.",
  "fix_type": "CONFIG_PATCH",
  "config_patch": {
    "pipeline": {
      "transform": [
        { "op": "map_values", "column": "age", "map": { "N/A": null } }
      ]
    }
  },
  "confidence": 0.91
}
```

Because the fix is expressed as a **config patch** rather than free-form code, it can be applied through the exact same validated path a human change goes through. The agent never writes Python; it edits declarative configuration.

#### 6.5.6 Validation & safe execution — the safety gate

This is the component that makes "agentic" responsible rather than reckless. **No proposal reaches production without passing this gate.**

```python
# agents/validator.py
from etl_engine.engine import ETLEngine
from config.schema import validate_config_schema   # JSON Schema
from config.patch import apply_merge_patch
from agents.sandbox import sample_input

def validate_fix(proposal: dict, ctx: dict) -> dict:
    if proposal["fix_type"] != "CONFIG_PATCH" or not proposal.get("config_patch"):
        return {"validated": False, "reason": "not an auto-applicable config change"}

    # 1. Build the candidate config and check it against the JSON Schema
    candidate = apply_merge_patch(ctx["config"], proposal["config_patch"])
    ok, err = validate_config_schema(candidate)
    if not ok:
        return {"validated": False, "reason": f"schema invalid: {err}"}

    # 2. Dry-run the candidate against a SMALL SAMPLE in an isolated sandbox
    try:
        ETLEngine(candidate, run_ctx={"dry_run": True,
                                      "sample": sample_input(ctx)}).run()
    except Exception as e:
        return {"validated": False, "reason": f"dry-run failed: {e}"}

    return {"validated": True, "candidate_config": candidate}
```

**Patch surface.** Before either check, the patch itself must stay inside the fields an agent is allowed to edit — `pipeline.transform`, `pipeline.validate`, `pipeline.extract.options` (`config/scope.AGENT_PATCHABLE`). A patch naming `tenant_id`, `resources`, `auto_fix`, `schedule` or any load/extract target is rejected outright. Without this, a schema-valid patch could redirect a tenant's writes into another tenant's schema, or lower its own `min_confidence`, and the dry-run (which swaps source and sink for temp files) would never notice.

The routing rule (`agents/router.py`) then enforces a **conjunction** of conditions before anything is auto-applied:

```
AUTO-APPLY  iff
      proposal.fix_type == "CONFIG_PATCH"
  AND verdict.validated is True                         (schema + dry-run passed)
  AND tenant.auto_fix.enabled is True
  AND proposal.fix_type ∈ tenant.auto_fix.allowed_fix_types
  AND proposal.confidence >= tenant.auto_fix.min_confidence
  AND dag_run.conf.auto_fix_attempt < tenant.auto_fix.max_attempts   (loop cap, default 3; §16)

OTHERWISE  ──► ESCALATE: write to the human review queue with the full
               diagnosis, the proposed patch, and the validation verdict attached.
```

Even when a fix is auto-applied, the change is **versioned and reversible** (the previous config is retained), and the run is re-triggered rather than the failed task being silently mutated. Anything that is a `DATA_FIX`, `CODE_CHANGE`, or `INFRA` issue — or any low-confidence or validation-failing proposal — is escalated to a human who now starts from a written diagnosis instead of a raw stack trace. *That* is where the 30-min → <10-min reduction comes from: even when the human stays in the loop, the expensive reading-and-diagnosing step is already done.

### 6.6 Data & metadata stores

A single PostgreSQL instance holds both tenant data (in per-tenant schemas) and platform metadata (in a shared `meta` schema). An object store (local volume in the demo, S3-compatible in production) holds raw inputs and quarantined records.

---

## 7. Data model

### 7.1 Metadata schema (`meta.*`)

```sql
-- Registry of tenants (mirrors the JSON configs, for queryability)
CREATE TABLE meta.tenants (
    tenant_id     TEXT PRIMARY KEY,
    display_name  TEXT NOT NULL,
    schedule      TEXT NOT NULL,
    auto_fix      JSONB NOT NULL,
    created_at    TIMESTAMPTZ DEFAULT now(),
    active        BOOLEAN DEFAULT true
);

-- One row per pipeline run; source of throughput + success metrics
CREATE TABLE meta.pipeline_runs (
    run_id        BIGSERIAL PRIMARY KEY,
    tenant_id     TEXT REFERENCES meta.tenants(tenant_id),
    dag_run_id    TEXT NOT NULL,
    started_at    TIMESTAMPTZ NOT NULL,
    finished_at   TIMESTAMPTZ,
    status        TEXT NOT NULL,            -- success | failed | quarantined
    rows_extracted INT,
    rows_loaded    INT,
    rows_quarantined INT
);

-- One row per failure; doubles as labeled training data for the classifier
CREATE TABLE meta.error_events (
    event_id      BIGSERIAL PRIMARY KEY,
    tenant_id     TEXT REFERENCES meta.tenants(tenant_id),
    run_id        BIGINT REFERENCES meta.pipeline_runs(run_id),
    occurred_at   TIMESTAMPTZ DEFAULT now(),
    log_excerpt   TEXT,
    predicted_category TEXT,               -- model output
    true_category      TEXT,               -- human-confirmed label (for retraining)
    resolved_at   TIMESTAMPTZ
);

-- One row per AI fix proposal and its outcome; powers the MTTR + acceptance metrics
CREATE TABLE meta.fix_proposals (
    proposal_id   BIGSERIAL PRIMARY KEY,
    event_id      BIGINT REFERENCES meta.error_events(event_id),
    root_cause    TEXT,
    fix           TEXT,
    fix_type      TEXT,                     -- CONFIG_PATCH | DATA_FIX | CODE_CHANGE | INFRA
    config_patch  JSONB,
    confidence    NUMERIC,
    outcome       TEXT,                     -- auto_applied | escalated | rejected | accepted
    decided_at    TIMESTAMPTZ
);
```

### 7.2 Per-tenant data schema

Each tenant gets its own schema, created at onboarding:

```sql
CREATE SCHEMA IF NOT EXISTS tenant_a;
CREATE TABLE tenant_a.records (
    ...,                                    -- columns defined by the tenant's load target
    tenant_id  TEXT NOT NULL DEFAULT 'tenant_a',   -- defense-in-depth tag
    loaded_at  TIMESTAMPTZ DEFAULT now()
);
```

The combination of schema-level separation and a row-level `tenant_id` tag means that even a hypothetical query bug is caught: a row that ends up in the wrong schema still carries the wrong tag and is detectable.

---

## 8. Technology stack

| Concern | Choice | Rationale |
|---------|--------|-----------|
| Language | Python 3.11 | Ecosystem (pandas, sklearn, Airflow), team familiarity |
| Orchestration | Apache Airflow 2.9+ | Mature scheduling, pools, callbacks, dynamic DAGs |
| Executor / concurrency | Celery + Redis | True parallel execution across workers; queues map to isolation |
| Transform runtime | pandas | Expressive, fits config-driven op chain |
| LLM | OpenAI **or** Groq (pluggable) | See note below + Appendix C |
| Error classification | scikit-learn (TF-IDF + LogReg) | Fast, cheap, interpretable, 85%+ on logs, honest to claim |
| Metadata + data store | PostgreSQL | Schema-per-tenant isolation, JSONB for configs/patches |
| Object storage | Local volume (demo) / S3-compatible (prod) | Raw inputs + quarantine |
| Containerization | Docker + docker-compose | Reproducible local stack; one-command demo |
| Config validation | JSON Schema | Fail-fast onboarding, same gate for human + AI changes |
| Synthetic data | Faker | Generate realistic volume to *measure* the 50K/day claim |

> **On "OpenAI" vs "Groq".** Your résumé title says OpenAI and a bullet says Groq. Rather than pick one and create an inconsistency, the design uses a thin **provider-agnostic LLM client** (Appendix C) with adapters for both, selected by an environment variable. This is genuinely good architecture (no vendor lock-in), and it makes *both* résumé phrasings literally true. Groq tends to be cheaper and faster for high-frequency log triage; OpenAI models are a drop-in alternative. Lead with whichever you prefer in the résumé.

---

## 9. Repository structure

```
agentic-pipeline/
├── docker-compose.yml          # airflow (scheduler/worker/webserver) + postgres + redis
├── Dockerfile                  # custom airflow image w/ project deps
├── requirements.txt
├── .env.example                # LLM_PROVIDER, OPENAI_API_KEY / GROQ_API_KEY, DB creds
│
├── tenants/                    # ← the entire onboarding surface
│   ├── tenant_a.json
│   ├── tenant_b.json
│   └── tenant_c.json
│
├── config/
│   ├── schema.py               # JSON Schema + validate_config_schema()
│   └── patch.py                # apply_merge_patch(), versioning
│
├── etl_engine/                 # Airflow-independent, unit-testable
│   ├── engine.py               # ETLEngine: extract→transform→validate→load
│   ├── extractors.py
│   ├── transformers.py         # registry pattern (@op)
│   ├── validators.py
│   └── loaders.py
│
├── dags/
│   └── tenant_dag_factory.py   # dynamic DAG generation from tenants/*.json
│
├── agents/                     # the agentic AI layer
│   ├── callbacks.py            # on_failure_agent (Airflow entry point)
│   ├── classifier.py           # loads ml/error_model.pkl, classify()
│   ├── diagnoser.py            # LLM root-cause + fix (structured JSON)
│   ├── validator.py            # schema check + sandbox dry-run
│   ├── router.py               # auto-apply vs escalate decision
│   ├── sandbox.py              # isolated sample-data dry runs
│   ├── llm.py                  # provider-agnostic client (OpenAI/Groq)
│   └── store.py                # metadata reads/writes
│
├── ml/
│   ├── train.py                # TF-IDF + LogReg, prints classification report
│   ├── make_dataset.py         # synthesize/label error logs
│   └── error_model.pkl
│
├── scripts/
│   ├── gen_synthetic_data.py   # Faker → 50K+ records/day across tenants
│   └── onboard_tenant.py       # scaffold + validate a new tenant config
│
├── tests/
│   ├── test_etl_engine.py
│   ├── test_isolation.py       # chaos test: fail one tenant, others survive
│   ├── test_onboarding_time.py # times config-drop → first success
│   └── test_classifier.py      # asserts held-out accuracy ≥ 0.85
│
└── docs/
    └── architecture.md         # this document
```

---

## 10. End-to-end workflows

### 10.1 Happy path — a scheduled tenant run

```
Airflow scheduler fires tenant_a's DAG (@hourly)
   └─► task `run_etl` is queued into pool `tenant_a_pool`
        └─► a Celery worker picks it up (only if a tenant_a pool slot is free)
             └─► ETLEngine(config).run():
                   • Extract  : read /data/tenant_a/input/2026-06-02.csv  → 2,100 rows
                   • Transform: rename → cast → drop_nulls → filter → dedupe → derive
                   • Validate : 2,085 pass schema; 15 quarantined → tenant_a quarantine
                   • Load     : append 2,085 rows to tenant_a.records
             └─► metrics {extracted:2100, loaded:2085, quarantined:15} written to
                 meta.pipeline_runs (status = success)
```

No agent involvement; the agent only wakes on failure.

### 10.2 Failure + agent intervention — the core scenario

A concrete walkthrough of the "age column gets text" example:

```mermaid
sequenceDiagram
    participant AF as Airflow Task (tenant_a)
    participant CB as on_failure_agent
    participant ML as Classifier (sklearn)
    participant LLM as Diagnoser (OpenAI/Groq)
    participant VAL as Validator (schema + dry-run)
    participant R as Router
    participant H as Human queue

    AF->>AF: cast(age→int) raises "could not convert 'N/A'"
    AF->>CB: on_failure_callback(context)
    CB->>CB: assemble context (log + config + metrics)
    CB->>ML: classify(context)
    ML-->>CB: "data_quality" (0.93)
    CB->>LLM: diagnose(context, "data_quality")
    LLM-->>CB: {root_cause, fix, fix_type: CONFIG_PATCH,<br/>config_patch: map 'N/A'→null, confidence: 0.91}
    CB->>VAL: validate_fix(proposal)
    VAL->>VAL: apply patch → JSON-Schema OK
    VAL->>VAL: dry-run on 200-row sample → succeeds
    VAL-->>CB: validated = true
    CB->>R: route(proposal, verdict)
    alt auto_fix enabled & CONFIG_PATCH allowed & conf ≥ 0.85 & validated
        R->>AF: apply versioned config patch, re-trigger DAG run
    else otherwise
        R->>H: escalate with diagnosis + patch + verdict attached
    end
    CB->>CB: persist error_event + fix_proposal
```

The key point: whether the fix is auto-applied or escalated, **the diagnosis is already written and validated** by the time a human (if any) looks at it.

### 10.3 New tenant onboarding (< 5 minutes)

```
1. Copy an existing config:        cp tenants/tenant_a.json tenants/tenant_d.json
2. Edit fields (id, source path, transform ops, load target)        ~2–3 min
3. Validate locally:               python scripts/onboard_tenant.py tenant_d
      → JSON Schema + tenant scope (config/loader.py) and a dry-run on a sample
      → FAILS FAST with a precise message if anything is wrong
4. Create schema + connection:     handled by onboard_tenant.py (idempotent)
5. Airflow auto-discovers the new config on its next DAG-folder scan
      → DAG `pipeline_tenant_d` appears; first run executes on schedule
```

Because step 3 catches misconfiguration before anything ships, onboarding is both fast *and* safe. There is no code to write, review, or deploy — the JSON file is the entire change. This is what the "<5 minutes / plug-and-play" claim measures (and §12.3 times it).

---

## 11. Implementation plan (phased)

Each phase has a concrete **definition of done (DoD)** and maps to specific résumé claims, so progress is always demonstrable.

### Phase 0 — Foundations *(½ day)*
- Repo scaffold, `requirements.txt`, `.env.example`, base `Dockerfile`.
- **DoD:** `docker-compose up` brings up Postgres + Redis; `pytest` runs an empty suite.

### Phase 1 — ETL engine, standalone *(1–2 days)*
- Implement `engine.py`, extractors/transformers/validators/loaders, registry pattern.
- One tenant config, run it from the CLI against a local CSV → Postgres.
- **DoD:** `test_etl_engine.py` green; a config runs end-to-end with **no Airflow**.
- **Backs:** the ETL-engine / config-driven foundation.

### Phase 2 — Airflow + one DAG *(1 day)*
- Add Airflow services to compose (scheduler, webserver, worker, Celery, Redis).
- Hand-wire one DAG calling the engine.
- **DoD:** one tenant's DAG runs on schedule in the Airflow UI.

### Phase 3 — Dynamic DAG factory + isolation *(2 days)*
- `tenant_dag_factory.py` generating DAGs from `tenants/*.json`.
- Create per-tenant pools, connections, and schemas (`onboard_tenant.py`).
- Three tenant configs.
- **DoD:** three DAGs appear automatically; `test_isolation.py` proves a failure in one tenant leaves the others unaffected.
- **Backs:** G2 (zero cross-tenant interference), G3 groundwork.

### Phase 4 — Volume + concurrency *(1–2 days)*
- `gen_synthetic_data.py` (Faker) producing 50K+ rows/day across tenants.
- Run tenants concurrently under the Celery executor; record throughput.
- **DoD:** `meta.pipeline_runs` shows ≥ 50K records/day processed; concurrent runs observed in the UI.
- **Backs:** G1 (50K+/day), G2 (under load).

### Phase 5 — Error dataset + classifier *(2 days)*
- `make_dataset.py`: synthesize/label ~200–500 logs across the 6 categories (seed real failures from Phase 3–4).
- `ml/train.py`: TF-IDF + LogReg; report held-out accuracy.
- **DoD:** `test_classifier.py` asserts accuracy ≥ 0.85; confusion matrix saved.
- **Backs:** G5 (85%+ accuracy).

### Phase 6 — Agentic layer *(2–3 days)*
- `on_failure_agent` callback; `diagnoser.py` (LLM, structured JSON); `validator.py` (schema + sandbox dry-run); `router.py` (auto-apply vs escalate).
- Provider-agnostic `llm.py` with OpenAI + Groq adapters.
- **DoD:** a deliberately broken run produces a persisted `fix_proposal`; a `CONFIG_PATCH` is validated and (for an opted-in tenant) auto-applied with the run re-triggered; everything else escalates.
- **Backs:** G4 (automated diagnosis), G7 (safety).

### Phase 7 — Metrics, MTTR, polish *(1–2 days)*
- Track baseline (manual) vs agent-assisted recovery time; per-tenant dashboards.
- README, this design doc, a short demo script/recording.
- **DoD:** a measured MTTR reduction (~40%) is recorded; repo is clean and reproducible.
- **Backs:** G6 (40% reduction), overall presentation.

**Suggested total:** ~2–3 focused weeks for a portfolio-grade build.

---

## 12. Testing & validation strategy — *making the claims defensible*

This section exists because each résumé bullet is a *measurable assertion*. For every claim, here is the test that produces the number.

### 12.1 "50K+ records/day" → throughput test
`gen_synthetic_data.py` produces date-partitioned inputs sized so the tenants collectively exceed 50K rows/day. After a simulated day of runs, query `meta.pipeline_runs`:
```sql
SELECT SUM(rows_loaded) FROM meta.pipeline_runs
WHERE started_at >= now() - interval '1 day';   -- assert ≥ 50000
```
The number is *observed from the metadata table*, not hand-waved.

### 12.2 "Zero cross-tenant interference" → chaos / isolation test
`test_isolation.py`: trigger all three tenants concurrently; inject a guaranteed failure into tenant B mid-run (e.g., a poisoned input row that fails the cast). Assert:
- tenant A and tenant C runs reach `success`,
- their `rows_loaded` match expected counts exactly,
- no rows carrying B's `tenant_id` appear in A's or C's schema,
- B's failure is contained to B's DAG run (the scheduler kept scheduling the others).

This is the literal proof of the isolation claim.

### 12.3 "<5 minutes onboarding" → timed onboarding test
`test_onboarding_time.py`: start a timer, drop a new config, run `onboard_tenant.py`, wait for the first successful DAG run, stop the timer. Assert under five minutes. (The fail-fast schema validation is what keeps this reliably fast.) The default variant runs the same steps the DAG task runs (load-time gate → connection → engine) and needs only Postgres; `ONBOARDING_LIVE_AIRFLOW=1` runs the literal version against the compose stack — the real factory picks the file up, the scheduler runs it, and the timer stops on the first `success` DAG run (measured ≈ 32 s). Companion tests assert that a misconfigured tenant is rejected before any schema, pool or connection is created.

### 12.4 "85%+ accuracy" → held-out evaluation
`test_classifier.py`: load `error_model.pkl`, evaluate on a stratified held-out split, assert accuracy ≥ 0.85, and save a `classification_report` + confusion matrix as artifacts you can screenshot.

### 12.5 "40% reduction in manual debugging" → MTTR comparison
Define MTTR as time-from-failure to time-to-resolution.
- **Baseline:** measure (or conservatively estimate from your own manual runs) the time to read a raw failure and write a fix — anchored at the ~30 min in the problem statement.
- **Agent-assisted:** measure time from the `error_event` row to the `fix_proposal` (auto-applied or human-accepted) using `occurred_at` → `decided_at`.
- Report the percentage reduction. With diagnosis pre-written and low-risk fixes auto-applied, landing around a ~40% reduction (30 min → <~10 min on the automated cases, with the average pulled down accordingly) is realistic and explainable.

---

## 13. Deployment & infrastructure

### 13.1 Local / demo (what ships in the repo)
A single `docker-compose.yml` brings up the whole stack:

```
services:
  postgres   – metadata + per-tenant data schemas
  redis      – Celery broker
  airflow-webserver
  airflow-scheduler
  airflow-worker   – Celery worker(s); scale with --scale airflow-worker=N
volumes:
  ./tenants  → /opt/airflow/tenants   (configs)
  ./data     → /data                  (inputs + quarantine)
```
One command (`docker-compose up`) reproduces the entire system — important for a portfolio reviewer who wants to run it.

### 13.2 Production considerations (described, not required for v1)
- Replace single Postgres with a managed instance; consider a separate metadata DB.
- Move secrets from `.env` to a secrets manager (Airflow's secrets backend, or cloud KMS); per-tenant connections become per-tenant secrets.
- Run on managed Airflow (MWAA / Cloud Composer / Astronomer) or Airflow-on-Kubernetes; isolation can escalate to per-tenant Celery **queues** or **namespaces**.
- Add structured log shipping (so the agent reads from a log store, not local files).
- Put an approval UI in front of the human escalation queue.

---

## 14. Observability & metrics

The metadata tables make the whole system measurable. Track:

- **Throughput** — `rows_loaded` per tenant per day (G1).
- **Reliability** — run success rate per tenant; quarantine rate (data-quality signal).
- **Isolation health** — count of any row whose `tenant_id` ≠ its schema (must be 0).
- **Classifier quality over time** — accuracy on newly labeled `error_events` (drift detection; G5).
- **Agent effectiveness** — proposal acceptance rate, auto-apply rate, and MTTR (`occurred_at`→`decided_at`) (G4, G6).
- **LLM cost/latency** — per-diagnosis tokens and time (informs OpenAI-vs-Groq choice).

A lightweight Airflow DAG can roll these up nightly into a `meta.daily_metrics` table for a simple dashboard.

---

## 15. Security & compliance

- **Tenant data isolation** — schema-per-tenant + per-tenant credentials + row-level `tenant_id` tag (§6.4).
- **Secrets** — never in configs or code; injected via env/secrets backend. Per-tenant connections prevent credential reuse across tenants.
- **AI blast-radius control** — the agent can only emit *config patches*, which pass the same JSON-Schema + dry-run gate as human changes; it cannot execute arbitrary code or write directly to tenant tables (§6.5.6).
- **Prompt-injection awareness** — log text sent to the LLM is treated as untrusted data; the diagnoser is constrained to return a fixed JSON shape and its output is *validated and dry-run*, never executed verbatim. A malicious log line cannot turn into an executed action because the only executable surface is a schema-checked config patch.
- **Auditability** — every failure, proposal, and decision is persisted (`error_events`, `fix_proposals`) with timestamps and outcomes.
- **Reversibility** — auto-applied config changes are versioned; rollback is restoring the prior config and re-triggering.

---

## 16. Risks & mitigations

| Risk | Mitigation |
|------|------------|
| LLM hallucinates a wrong/unsafe fix | It can only propose *config patches*, which must pass JSON-Schema validation **and** a sandbox dry-run before applying; otherwise escalate. Confidence floor + per-tenant allowlist gate auto-apply. |
| Classifier accuracy degrades over time (drift) | Every failure becomes labeled training data; retrain periodically; monitor accuracy on fresh labels. |
| Dynamic DAG generation hides errors in a bad config | Configs are JSON-Schema-validated at load; `onboard_tenant.py` dry-runs before a tenant goes live. |
| One tenant still impacts others via shared DB | Schema-per-tenant + connection pooling limits per tenant; production path escalates to per-tenant queues/namespaces. |
| Celery/Redis becomes a bottleneck under load | Scale workers horizontally; pools cap per-tenant slot usage so scaling is fair. |
| Vendor lock-in / cost (LLM) | Provider-agnostic client (Appendix C) lets you switch OpenAI ↔ Groq by env var; classifier handles routing cheaply so the LLM is called only on actual failures. |
| Auto-fix loops (a fix triggers another failure) | Each agent re-trigger carries `auto_fix_attempt` in `dag_run.conf`; once `auto_fix.max_attempts` (default 3) chained auto-fix runs have failed, the router forces escalation. |
| Agent patch widens its own reach (redirects writes, lowers its confidence floor) | Patches are limited to `pipeline.transform` / `.validate` / `.extract.options`; identity, resources, auto-fix policy and load/extract targets are human-only (§6.5.6). |

---

## 17. Future enhancements

- **Streaming / near-real-time ingestion** (Kafka source extractor) alongside batch.
- **Richer remediation** — let the agent open a PR with the config patch instead of (or in addition to) auto-applying, for git-reviewed changes.
- **Feedback-trained diagnosis** — use human accept/reject decisions on proposals to fine-tune prompts or a small reranker.
- **Per-tenant SLAs** with Airflow SLA misses feeding the agent as a distinct signal.
- **Data-contract enforcement** — promote the `validate` block into versioned, tenant-published schemas with breaking-change detection.
- **Cost-aware model routing** — use the cheap classifier's confidence to decide whether the (more expensive) LLM is even needed.

---

## 18. Appendix

### Appendix A — Tenant config JSON Schema (abridged)

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "type": "object",
  "required": ["tenant_id", "schedule", "resources", "pipeline"],
  "properties": {
    "tenant_id":   { "type": "string", "pattern": "^[a-z0-9_]+$" },
    "display_name":{ "type": "string" },
    "schedule":    { "type": "string" },
    "resources": {
      "type": "object",
      "required": ["pool", "pool_slots", "max_active_runs"],
      "properties": {
        "pool":            { "type": "string" },
        "pool_slots":      { "type": "integer", "minimum": 1 },
        "max_active_runs": { "type": "integer", "minimum": 1 },
        "priority_weight": { "type": "integer", "minimum": 1 }
      }
    },
    "auto_fix": {
      "type": "object",
      "properties": {
        "enabled":          { "type": "boolean" },
        "allowed_fix_types":{ "type": "array",
          "items": { "enum": ["CONFIG_PATCH","DATA_FIX","CODE_CHANGE","INFRA"] } },
        "min_confidence":   { "type": "number", "minimum": 0, "maximum": 1 }
      }
    },
    "pipeline": {
      "type": "object",
      "required": ["extract", "transform", "load"],
      "properties": {
        "extract": {
          "type": "object",
          "required": ["type"],
          "properties": {
            "type": { "enum": ["csv","json","postgres","api","s3"] }
          }
        },
        "transform": {
          "type": "array",
          "items": {
            "type": "object",
            "required": ["op"],
            "properties": {
              "op": { "enum": ["rename","cast","drop_nulls","fillna",
                               "filter","dedupe","derive","map_values"] }
            }
          }
        },
        "validate": { "type": "object" },
        "load": {
          "type": "object",
          "required": ["type"],
          "properties": {
            "type": { "enum": ["postgres","csv","parquet"] }
          }
        }
      }
    }
  }
}
```

### Appendix B — Résumé claim → evidence map

| Résumé bullet | Component(s) | Proof |
|---------------|-------------|-------|
| Multi-tenant pipeline w/ tenant-level isolation, 50K+ records/day | §6.4 isolation, §6.2 engine, §13 deploy | §12.1 throughput query; §12.2 isolation test |
| Concurrent execution via Airflow, zero cross-tenant interference under load | §6.3 Celery executor, §6.4 pools | §12.2 chaos test (fail B, A/C unaffected) |
| Onboarding < 5 min via JSON-driven ETL engine, plug-and-play | §6.1 config, §6.2 registry, §10.3 onboarding | §12.3 timed onboarding test |
| Automated log analysis with LLM for real-time debug suggestions | §6.5.2 callback, §6.5.4 diagnoser | persisted `fix_proposals` from a broken run |
| Error-classification model at 85%+ accuracy, ~40% less manual debugging | §6.5.3 classifier, §6.5.6 safe-exec | §12.4 held-out accuracy; §12.5 MTTR comparison |

### Appendix C — Provider-agnostic LLM client

```python
# agents/llm.py
import os

PROVIDER = os.getenv("LLM_PROVIDER", "groq")   # "groq" or "openai"

def chat(system: str, user: str, temperature: float = 0.2) -> str:
    msgs = [{"role": "system", "content": system},
            {"role": "user",   "content": user}]
    if PROVIDER == "openai":
        from openai import OpenAI
        client = OpenAI()                          # OPENAI_API_KEY
        r = client.chat.completions.create(
            model=os.getenv("OPENAI_MODEL", "gpt-4o-mini"),
            messages=msgs, temperature=temperature,
            response_format={"type": "json_object"})
        return r.choices[0].message.content
    else:
        from groq import Groq
        client = Groq()                            # GROQ_API_KEY
        r = client.chat.completions.create(
            model=os.getenv("GROQ_MODEL", "llama-3.3-70b-versatile"),
            messages=msgs, temperature=temperature)
        return r.choices[0].message.content
```
Switching providers is a one-line env change (`LLM_PROVIDER=openai`), which is why both the "OpenAI API" and "Groq APIs" phrasings in the résumé are accurate.

### Appendix D — Glossary

- **DAG** — Directed Acyclic Graph; Airflow's unit of orchestration.
- **Pool** — Airflow construct that caps concurrent task slots for a group of tasks.
- **MTTR** — Mean Time To Recovery; time from failure to resolution.
- **ETL** — Extract, Transform, Load.
- **JSON-Merge-Patch** — a standard way to express a partial change to a JSON document (used for config patches).
- **TF-IDF** — Term Frequency–Inverse Document Frequency; the text-vectorization step feeding the classifier.
- **Quarantine** — holding rows that fail validation instead of dropping them or failing the whole run.

---

*End of document.*
