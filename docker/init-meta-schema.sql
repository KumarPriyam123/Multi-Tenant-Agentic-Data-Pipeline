-- Metadata schema (meta.*) — architecture.md §7.1
-- Runs on a FRESH Postgres volume via /docker-entrypoint-initdb.d.
-- For an already-initialised volume, apply idempotently with:
--     python scripts/init_meta_db.py
-- Every statement is IF NOT EXISTS so both paths are safe to re-run.

CREATE SCHEMA IF NOT EXISTS meta;

-- Registry of tenants (mirrors the JSON configs, for queryability).
-- Columns carry DEFAULTs so a run recorder can upsert with only tenant_id.
CREATE TABLE IF NOT EXISTS meta.tenants (
    tenant_id     TEXT PRIMARY KEY,
    display_name  TEXT NOT NULL DEFAULT '',
    schedule      TEXT NOT NULL DEFAULT '',
    auto_fix      JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at    TIMESTAMPTZ DEFAULT now(),
    active        BOOLEAN DEFAULT true
);

-- One row per pipeline run; source of throughput + success metrics.
CREATE TABLE IF NOT EXISTS meta.pipeline_runs (
    run_id           BIGSERIAL PRIMARY KEY,
    tenant_id        TEXT REFERENCES meta.tenants(tenant_id),
    dag_run_id       TEXT NOT NULL,
    started_at       TIMESTAMPTZ NOT NULL,
    finished_at      TIMESTAMPTZ,
    status           TEXT NOT NULL,            -- success | failed | quarantined
    rows_extracted   INT,
    rows_loaded      INT,
    rows_quarantined INT
);

CREATE INDEX IF NOT EXISTS ix_pipeline_runs_started
    ON meta.pipeline_runs (started_at);
CREATE INDEX IF NOT EXISTS ix_pipeline_runs_tenant
    ON meta.pipeline_runs (tenant_id);

-- One row per failure; doubles as labeled training data for the classifier.
CREATE TABLE IF NOT EXISTS meta.error_events (
    event_id           BIGSERIAL PRIMARY KEY,
    tenant_id          TEXT REFERENCES meta.tenants(tenant_id),
    run_id             BIGINT REFERENCES meta.pipeline_runs(run_id),
    occurred_at        TIMESTAMPTZ DEFAULT now(),
    log_excerpt        TEXT,
    predicted_category TEXT,
    true_category      TEXT,
    resolved_at        TIMESTAMPTZ
);

-- One row per AI fix proposal and its outcome; powers the MTTR + acceptance metrics.
CREATE TABLE IF NOT EXISTS meta.fix_proposals (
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
