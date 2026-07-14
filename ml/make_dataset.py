"""Build a labeled error-log dataset for the 6-category classifier.

Strategy (architecture.md §6.5.3):
  1. Seed with REAL failure signatures observed in Phases 3-4 (validator fails,
     cast errors, connection errors) and any rows already in meta.error_events.
  2. Augment with templated synthetic variants so each of the 6 categories has
     ~75 clean, separable examples (~450 total).

Categories: connection_error, schema_mismatch, null_violation, timeout,
            auth_failure, data_quality.

Output: ml/error_dataset.csv  (columns: text,label)

Usage:
    python ml/make_dataset.py               # ~75/class
    python ml/make_dataset.py --per-class 90
"""
from __future__ import annotations

import argparse
import os
import random
from pathlib import Path

import pandas as pd

CATEGORIES = [
    "connection_error",
    "schema_mismatch",
    "null_violation",
    "timeout",
    "auth_failure",
    "data_quality",
]

_OUT = Path(__file__).parent / "error_dataset.csv"

# ---------------------------------------------------------------------------
# Fill pools
# ---------------------------------------------------------------------------
_TENANTS = ["tenant_a", "tenant_b", "tenant_c", "tenant_d", "tenant_e"]
_COLS = ["email", "amount", "age", "tracking_id", "patient_id", "cost", "fee", "order_id", "weight_kg"]
_TABLES = ["tenant_a.records", "tenant_b.records", "tenant_c.records", "meta.pipeline_runs"]
_HOSTS = ["postgres", "localhost", "tenant_a_db", "tenant_b_db", "redis"]
_PORTS = ["5432", "5434", "6379"]
_BADVALS = ["N/A", "n/a", "unknown", "-", "null", "TBD", "??", "1,234", "$50"]
_DS = ["2026-06-02", "2026-07-14", "2026-07-15", "2024-01-01"]

# ---------------------------------------------------------------------------
# REAL failure signatures captured from Phases 3-4 (grounding the synthetic set)
# ---------------------------------------------------------------------------
_REAL_SEEDS: list[tuple[str, str]] = [
    # tenant_b isolation test — required tracking_id null, on_violation=fail
    ("Validation failed: 1 bad rows. First offender: {'shipper': 'UPS', 'tracking_id': None}", "null_violation"),
    # test_cast_error_propagates — data_quality cast failure
    ("ValueError: could not convert string to float: 'N/A'", "data_quality"),
    ("ValueError: could not convert string to float: 'not_a_number'", "data_quality"),
    # loader when Postgres DSN unreachable
    ("psycopg2.OperationalError: could not connect to server: Connection refused\n\tIs the server running on host \"postgres\" (172.18.0.2) and accepting TCP/IP connections on port 5432?", "connection_error"),
    # unknown transform op / missing column surfaced by engine
    ("ValueError: Unknown transform op: normaliz", "schema_mismatch"),
    ("KeyError: \"['e-mail'] not found in axis\"", "schema_mismatch"),
]

# ---------------------------------------------------------------------------
# Templates per category — distinct vocabularies keep the classes separable
# ---------------------------------------------------------------------------
_TEMPLATES: dict[str, list[str]] = {
    "connection_error": [
        "psycopg2.OperationalError: could not connect to server: Connection refused. Is the server running on host \"{host}\" port {port}?",
        "sqlalchemy.exc.OperationalError: (psycopg2.OperationalError) connection to server at \"{host}\", port {port} failed",
        "OperationalError: server closed the connection unexpectedly while querying {table}",
        "redis.exceptions.ConnectionError: Error 111 connecting to {host}:{port}. Connection refused.",
        "ConnectionResetError: [Errno 104] Connection reset by peer during load to {table}",
        "psycopg2.OperationalError: could not translate host name \"{host}\" to address",
        "requests.exceptions.ConnectionError: HTTPConnectionPool(host='{host}', port={port}): Max retries exceeded",
        "OperationalError: connection to {host} failed: FATAL could not connect, ECONNREFUSED",
        "socket.gaierror: [Errno -2] Name or service not known: {host}",
        "psycopg2.InterfaceError: connection already closed while writing {tenant} records",
    ],
    "schema_mismatch": [
        "KeyError: \"['{col}'] not found in axis\" while applying rename for {tenant}",
        "KeyError: '{col}' — column missing from source file {ds}.csv",
        "ValueError: Unknown transform op: {op}",
        "pandas.errors.UndefinedVariableError: name '{col}' is not defined in filter expr",
        "psycopg2.errors.UndefinedColumn: column \"{col}\" of relation \"{table}\" does not exist",
        "schema drift detected: source added unexpected column '{col}' for {tenant}",
        "KeyError: '{col}' during dedupe keys lookup for {tenant}",
        "ValueError: cannot reindex on an axis with duplicate labels: column '{col}' appears twice",
        "column count mismatch: expected 5 columns, source {ds}.csv delivered 7",
        "psycopg2.errors.UndefinedColumn: relation \"{table}\" has no column named \"{col}\"",
    ],
    "null_violation": [
        "psycopg2.errors.NotNullViolation: null value in column \"{col}\" of relation \"{table}\" violates not-null constraint",
        "Validation failed: {n} bad rows. First offender: {{'{col}': None}}",
        "IntegrityError: NOT NULL constraint failed: {table}.{col}",
        "drop_nulls removed all rows: required column '{col}' was entirely null for {tenant}",
        "validation error: required field '{col}' is null in {n} rows",
        "psycopg2.errors.NotNullViolation: column \"{col}\" contains null values, cannot load {tenant}",
        "ValueError: Validation failed: {n} bad rows. First offender: {{'{col}': None, 'amount': 5.0}}",
        "null_violation: {n} records missing mandatory '{col}' field",
        "IntegrityError: null value in column \"{col}\" violates not-null constraint on {table}",
        "required '{col}' missing: {n} rows failed on_violation=fail",
    ],
    "timeout": [
        "TimeoutError: query against {table} exceeded statement_timeout of 30000ms",
        "psycopg2.errors.QueryCanceled: canceling statement due to statement timeout on {table}",
        "airflow.exceptions.AirflowTaskTimeout: Timeout, task run_etl for {tenant} exceeded execution_timeout",
        "TimeoutError: task duration exceeded time budget of 300s for {tenant}",
        "concurrent.futures.TimeoutError: extract from {host} timed out after 60s",
        "celery.exceptions.SoftTimeLimitExceeded: run_etl exceeded soft time limit",
        "socket.timeout: read timed out while extracting {ds}.csv from {host}",
        "DagRun timeout: pipeline_{tenant} exceeded dagrun_timeout, marking failed",
        "requests.exceptions.ReadTimeout: HTTPSConnectionPool(host='{host}'): Read timed out. (read timeout=30)",
        "deadline exceeded: load to {table} did not complete within allotted window",
    ],
    "auth_failure": [
        "psycopg2.OperationalError: FATAL: password authentication failed for user \"{tenant}_admin\"",
        "authentication failed: invalid credentials for connection {tenant}_db",
        "requests.exceptions.HTTPError: 401 Client Error: Unauthorized for url https://{host}/api",
        "psycopg2.OperationalError: FATAL: role \"{tenant}_admin\" does not exist",
        "openai.AuthenticationError: Incorrect API key provided; expired token",
        "PermissionError: permission denied for relation {table}",
        "psycopg2.errors.InsufficientPrivilege: permission denied for schema {tenant}",
        "auth error: API token expired for {tenant}, HTTP 403 Forbidden",
        "FATAL: password authentication failed; invalid username or password for {host}",
        "groq.AuthenticationError: 401 invalid_api_key: the provided API key is invalid",
    ],
    "data_quality": [
        "ValueError: could not convert string to float: '{badval}'",
        "ValueError: invalid literal for int() with base 10: '{badval}'",
        "ValueError: Validation failed: {n} bad rows — '{col}' out of range (age 200 > 120)",
        "pandas cast error: column '{col}' contains non-numeric value '{badval}'",
        "data_quality: {n} rows quarantined from {tenant}, '{col}' failed range check",
        "ValueError: could not convert string to float: '{badval}' in column {col}",
        "ParserError: Error tokenizing data. C error: Expected 5 fields in {ds}.csv, saw 7",
        "validation: '{col}' = '{badval}' is not a valid number, {n} rows quarantined",
        "OverflowError: value '{badval}' in '{col}' exceeds allowed bounds for {tenant}",
        "UnicodeDecodeError: 'utf-8' codec can't decode byte in {ds}.csv, malformed input",
    ],
}

_OPS = ["normaliz", "uppercase", "trim_ws", "explode", "pivot"]


def _fill(template: str, rng: random.Random) -> str:
    return template.format(
        tenant=rng.choice(_TENANTS),
        col=rng.choice(_COLS),
        table=rng.choice(_TABLES),
        host=rng.choice(_HOSTS),
        port=rng.choice(_PORTS),
        badval=rng.choice(_BADVALS),
        ds=rng.choice(_DS),
        n=rng.randint(1, 240),
        op=rng.choice(_OPS),
    )


def _read_error_events() -> list[tuple[str, str]]:
    """Best-effort pull of labeled rows from meta.error_events (empty pre-Phase 6)."""
    dsn = os.environ.get("POSTGRES_DSN", "postgresql://tenant_admin:changeme@localhost:5434/tenant_platform")
    try:
        import psycopg2  # noqa: PLC0415

        with psycopg2.connect(dsn, connect_timeout=2) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT log_excerpt, COALESCE(true_category, predicted_category) "
                    "FROM meta.error_events "
                    "WHERE log_excerpt IS NOT NULL "
                    "  AND COALESCE(true_category, predicted_category) = ANY(%s)",
                    (CATEGORIES,),
                )
                rows = [(t, c) for t, c in cur.fetchall() if t and c]
        if rows:
            print(f"  [seed] pulled {len(rows)} real rows from meta.error_events")
        return rows
    except Exception:
        return []


def build(per_class: int, seed: int = 42) -> pd.DataFrame:
    rng = random.Random(seed)
    records: list[tuple[str, str]] = []

    # 1. Real seeds + any DB-captured events
    records.extend(_REAL_SEEDS)
    records.extend(_read_error_events())

    # 2. Templated synthetic — unique per class up to per_class
    for cat in CATEGORIES:
        have = {t for t, c in records if c == cat}
        templates = _TEMPLATES[cat]
        attempts = 0
        while len(have) < per_class and attempts < per_class * 50:
            attempts += 1
            text = _fill(rng.choice(templates), rng)
            if text not in have:
                have.add(text)
                records.append((text, cat))

    df = pd.DataFrame(records, columns=["text", "label"]).drop_duplicates("text")
    df = df.sample(frac=1.0, random_state=seed).reset_index(drop=True)
    return df


def main() -> None:
    p = argparse.ArgumentParser(description="Build error-classification dataset")
    p.add_argument("--per-class", type=int, default=75)
    p.add_argument("--out", type=str, default=str(_OUT))
    args = p.parse_args()

    df = build(args.per_class)
    df.to_csv(args.out, index=False)
    print(f"\nWrote {len(df)} rows -> {args.out}")
    print(df["label"].value_counts().to_string())


if __name__ == "__main__":
    main()
