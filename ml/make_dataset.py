"""Build a labeled error-log dataset for the 6-category classifier.

Strategy (architecture.md §6.5.3):
  1. Seed with REAL failure shapes captured in Phases 3-4 (the cast/validator
     errors the ETL engine actually raises, plus the psycopg2 / infra errors the
     stack produces).
  2. Augment each category with templated synthetic variants — randomised table
     names, columns, hosts, users, numbers — so the classifier sees lexical
     variety, not memorised strings.

Categories are kept lexically distinct (each has signature tokens that rarely
appear in the others) so labels are clean and the 85% bar is honestly reachable.

Output: ml/error_dataset.csv  (columns: text,label)

Usage:
    python ml/make_dataset.py
    python ml/make_dataset.py --per-category 80
"""
from __future__ import annotations

import argparse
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

_ARTIFACT = Path(__file__).parent / "error_dataset.csv"

# Randomised fillers shared across templates
_TABLES = ["records", "orders", "shipments", "appointments", "invoices", "patients"]
_SCHEMAS = ["tenant_a", "tenant_b", "tenant_c", "tenant_d", "public"]
_COLUMNS = ["email", "amount", "age", "tracking_id", "patient_id", "cost", "fee", "order_id"]
_HOSTS = ["postgres", "db.internal", "10.0.0.5", "tenant-db", "redis", "localhost"]
_USERS = ["tenant_admin", "airflow", "etl_worker", "svc_tenant_b"]
_VALUES = ["N/A", "unknown", "TBD", "n/a", "--", "null", "?", "pending"]


def _real_seeds() -> list[tuple[str, str]]:
    """Verbatim failure shapes the platform actually emits in Phases 1-4."""
    return [
        # data_quality — the exact cast failure from the ETL engine
        ("ValueError: could not convert string to float: 'N/A'", "data_quality"),
        ("ValueError: could not convert string to float: 'n/a'", "data_quality"),
        ("ValueError: invalid literal for int() with base 10: 'unknown'", "data_quality"),
        # null_violation — the validator's on_violation=fail message (tenant_b)
        ("ValueError: Validation failed: 1 bad rows. First offender: {'tracking_id': None, 'cost': 10.0}", "null_violation"),
        ("ValueError: Validation failed: 3 bad rows. First offender: {'email': None, 'amount': 5.0}", "null_violation"),
        # schema_mismatch — pandas rename/select on a missing column
        ("KeyError: \"['e-mail'] not found in axis\"", "schema_mismatch"),
        ("KeyError: 'amount'", "schema_mismatch"),
        # connection_error — psycopg2 against the tenant DB
        ("psycopg2.OperationalError: could not connect to server: Connection refused", "connection_error"),
        ("psycopg2.OperationalError: server closed the connection unexpectedly", "connection_error"),
        # timeout — statement timeout on a heavy tenant load
        ("psycopg2.errors.QueryCanceled: canceling statement due to statement timeout", "timeout"),
        # auth_failure — expired/rotated tenant credential
        ("psycopg2.OperationalError: FATAL: password authentication failed for user \"tenant_admin\"", "auth_failure"),
    ]


def _templates() -> dict[str, list[str]]:
    """Per-category templates with {placeholders} filled at generation time."""
    return {
        "connection_error": [
            "psycopg2.OperationalError: could not connect to server: Connection refused\n\tIs the server running on host \"{host}\" and accepting TCP/IP connections on port {port}?",
            "psycopg2.OperationalError: connection to server at \"{host}\", port {port} failed: Connection refused",
            "psycopg2.OperationalError: server closed the connection unexpectedly\n\tThis probably means the server terminated abnormally",
            "redis.exceptions.ConnectionError: Error 111 connecting to {host}:6379. Connection refused.",
            "OperationalError: could not translate host name \"{host}\" to address: Name or service not known",
            "ConnectionResetError: [Errno 104] Connection reset by peer while reading from {host}",
            "psycopg2.OperationalError: connection reset by peer at host {host}",
            "sqlalchemy.exc.OperationalError: (psycopg2.OperationalError) could not connect to server {host}:{port}",
        ],
        "schema_mismatch": [
            "KeyError: \"['{col}'] not found in axis\"",
            "KeyError: '{col}'",
            "KeyError: \"None of [Index(['{col}'], dtype='object')] are in the [columns]\"",
            "psycopg2.errors.UndefinedColumn: column \"{col}\" does not exist\nLINE 1: SELECT {col} FROM {schema}.{table}",
            "pandas.errors.MergeError: column {col} not found in DataFrame while renaming",
            "ValueError: Length mismatch: Expected axis has {n} elements, new values have {m} elements",
            "KeyError: 'Column {col} referenced in transform step is missing from source {schema}.{table}'",
            "psycopg2.errors.UndefinedColumn: column {table}.{col} does not exist",
        ],
        "null_violation": [
            "psycopg2.errors.NotNullViolation: null value in column \"{col}\" of relation \"{table}\" violates not-null constraint",
            "ValueError: Validation failed: {n} bad rows. First offender: {{'{col}': None}}",
            "IntegrityError: null value in column \"{col}\" violates not-null constraint\nDETAIL: Failing row contains (null).",
            "ValueError: Validation failed: {n} bad rows. First offender: {{'{col}': None, 'amount': {m}.0}}",
            "psycopg2.errors.NotNullViolation: null value in column \"{col}\" of relation \"{schema}.{table}\" violates not-null constraint",
            "DataError: required column {col} contains {n} null values but is declared required=true",
            "ValueError: required field '{col}' is null in {n} rows for tenant {schema}",
        ],
        "timeout": [
            "psycopg2.errors.QueryCanceled: canceling statement due to statement timeout",
            "psycopg2.OperationalError: canceling statement due to statement timeout on {schema}.{table}",
            "TimeoutError: task run_etl exceeded the {n}s execution timeout and was killed",
            "requests.exceptions.ReadTimeout: HTTPSConnectionPool(host='{host}', port={port}): Read timed out. (read timeout={n})",
            "airflow.exceptions.AirflowTaskTimeout: Timeout, PID: {m} — task exceeded {n} seconds",
            "socket.timeout: timed out while waiting for {host} to respond after {n}s",
            "psycopg2.extensions.QueryCanceledError: canceling statement due to statement timeout",
            "TimeoutError: connection pool exhausted, timed out waiting for a slot after {n}s",
        ],
        "auth_failure": [
            "psycopg2.OperationalError: FATAL: password authentication failed for user \"{user}\"",
            "psycopg2.OperationalError: FATAL: role \"{user}\" does not exist",
            "requests.exceptions.HTTPError: 401 Client Error: Unauthorized for url: https://api.{host}/v1/extract",
            "openai.AuthenticationError: Error code: 401 - Incorrect API key provided",
            "PermissionError: permission denied for schema {schema} to user \"{user}\"",
            "psycopg2.errors.InsufficientPrivilege: permission denied for table {schema}.{table}",
            "TokenExpiredError: the access token for tenant {schema} expired at {n}:00 and was rejected",
            "HTTPError: 403 Forbidden — authentication token invalid or expired for user {user}",
        ],
        "data_quality": [
            "ValueError: could not convert string to float: '{value}'",
            "ValueError: invalid literal for int() with base 10: '{value}'",
            "pandas.errors.ParserError: Error tokenizing data. C error: Expected {n} fields in line {m}, saw {p}",
            "ValueError: Validation failed: {n} bad rows. First offender: {{'age': {p}}}  (age out of range 0..120)",
            "ValueError: could not convert string to float: '{value}' in column {col}",
            "ValueError: time data '{value}' does not match format '%Y-%m-%d'",
            "OverflowError: value {p} in column {col} is out of range for the target type",
            "UnicodeDecodeError: 'utf-8' codec can't decode byte in {schema}/{table} input file",
        ],
    }


def build_dataset(per_category: int = 70, seed: int = 42) -> pd.DataFrame:
    """Return a shuffled DataFrame(text,label) with ~per_category rows/class."""
    rng = random.Random(seed)
    templates = _templates()
    rows: list[tuple[str, str]] = list(_real_seeds())
    # Global dedup: no text may appear twice anywhere (prevents train/test leakage
    # when a placeholder-free template collides with a real seed).
    all_texts: set[str] = {t for t, _ in rows}

    def fill(t: str) -> str:
        return t.format(
            host=rng.choice(_HOSTS),
            port=rng.choice([5432, 5434, 8080, 443]),
            col=rng.choice(_COLUMNS),
            table=rng.choice(_TABLES),
            schema=rng.choice(_SCHEMAS),
            user=rng.choice(_USERS),
            value=rng.choice(_VALUES),
            n=rng.randint(1, 600),
            m=rng.randint(1, 500),
            p=rng.randint(100, 999),
        )

    for cat, tmpls in templates.items():
        have = sum(1 for _, lbl in rows if lbl == cat)
        need = max(0, per_category - have)
        attempts = 0
        while need > 0 and attempts < need * 60:
            attempts += 1
            text = fill(rng.choice(tmpls))
            if text in all_texts:
                continue
            all_texts.add(text)
            rows.append((text, cat))
            need -= 1

    df = pd.DataFrame(rows, columns=["text", "label"])
    return df.sample(frac=1.0, random_state=seed).reset_index(drop=True)


def main() -> None:
    ap = argparse.ArgumentParser(description="Build the error-log dataset")
    ap.add_argument("--per-category", type=int, default=70)
    ap.add_argument("--out", type=str, default=str(_ARTIFACT))
    args = ap.parse_args()

    df = build_dataset(per_category=args.per_category)
    Path(args.out).parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(args.out, index=False)
    print(f"Wrote {len(df)} rows -> {args.out}")
    print(df["label"].value_counts().to_string())


if __name__ == "__main__":
    main()
