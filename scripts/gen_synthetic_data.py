"""Generate synthetic, date-partitioned tenant inputs with Faker.

The three seeded tenants collectively exceed 50,000 rows/day by default
(20k + 15k + 20k = 55k). Per-tenant volume is configurable so you can dial the
throughput number up or down.

Each file is written to  <base>/<tenant_id>/input/<YYYY-MM-DD>.csv  with the RAW
column names each tenant's pipeline expects (pre-rename), and the data is shaped
to survive the transform chain (unique keys, positive amounts, valid ages) so
loaded ≈ generated.

Usage:
    python scripts/gen_synthetic_data.py --days 1
    python scripts/gen_synthetic_data.py --days 3 --rows-a 30000 --rows-b 20000
    python scripts/gen_synthetic_data.py --rows 5000        # same count for all
"""
from __future__ import annotations

import argparse
import os
from datetime import date, datetime, timedelta
from pathlib import Path

import pandas as pd
from faker import Faker

# Default per-tenant daily volume — collectively 55,000 (> 50K DoD).
DEFAULT_ROWS: dict[str, int] = {"tenant_a": 20_000, "tenant_b": 15_000, "tenant_c": 20_000}

_SHIPPERS = ["FedEx", "UPS", "DHL", "USPS", "Amazon"]
_CITIES = ["NYC", "LA", "Chicago", "Houston", "Phoenix", "Dallas", "Seattle"]
_DOCTORS = ["Dr. Smith", "Dr. Jones", "Dr. Lee", "Dr. Patel", "Dr. Garcia"]


def _base_dir() -> Path:
    return Path(os.environ.get("DATA_DIR", "data"))


def _gen_tenant_a(fake: Faker, n: int, ds: str) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "e-mail": [fake.unique.email() for _ in range(n)],
            "amt": [round(fake.pyfloat(min_value=1, max_value=5000, right_digits=2), 2) for _ in range(n)],
            "age": [fake.random_int(min=18, max=95) for _ in range(n)],
            "order_id": list(range(1, n + 1)),
        }
    )


def _gen_tenant_b(fake: Faker, n: int, ds: str) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "shipper": [fake.random_element(_SHIPPERS) for _ in range(n)],
            "dest": [fake.random_element(_CITIES) for _ in range(n)],
            "wt": [round(fake.pyfloat(min_value=0.1, max_value=100, right_digits=2), 2) for _ in range(n)],
            "cost": [round(fake.pyfloat(min_value=1, max_value=2000, right_digits=2), 2) for _ in range(n)],
            "tracking_id": [f"TRK-{ds}-{i:07d}" for i in range(n)],
        }
    )


def _gen_tenant_c(fake: Faker, n: int, ds: str) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "patient_id": [f"P-{ds}-{i:07d}" for i in range(n)],
            "doc": [fake.random_element(_DOCTORS) for _ in range(n)],
            "fee_usd": [round(fake.pyfloat(min_value=20, max_value=1000, right_digits=2), 2) for _ in range(n)],
            "duration_min": [fake.random_int(min=10, max=120) for _ in range(n)],
            "appointment_date": [ds] * n,
        }
    )


_GENERATORS = {
    "tenant_a": _gen_tenant_a,
    "tenant_b": _gen_tenant_b,
    "tenant_c": _gen_tenant_c,
}


def generate(rows: dict[str, int], days: int, start: date, base: Path) -> dict[str, int]:
    """Write one CSV per tenant per day. Returns {tenant_id: total_rows_written}."""
    fake = Faker()
    Faker.seed(42)
    written: dict[str, int] = {tid: 0 for tid in rows}

    dates = [start - timedelta(days=offset) for offset in range(days)]
    for ds_date in dates:
        ds = ds_date.isoformat()
        for tid, n in rows.items():
            if n <= 0:
                continue
            fake.unique.clear()  # reset uniqueness pool per file
            df = _GENERATORS[tid](fake, n, ds)
            out = base / tid / "input" / f"{ds}.csv"
            out.parent.mkdir(parents=True, exist_ok=True)
            df.to_csv(out, index=False)
            written[tid] += n
            print(f"  [OK] {tid} {ds} -> {n:,} rows  ({out})")
    return written


def _parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Faker synthetic tenant data generator")
    p.add_argument("--days", type=int, default=1, help="number of date-partitioned files per tenant")
    p.add_argument("--date", type=str, default=None, help="most recent date (YYYY-MM-DD); default today")
    p.add_argument("--rows", type=int, default=None, help="rows/day for ALL tenants (overrides defaults)")
    p.add_argument("--rows-a", type=int, default=None, help="rows/day for tenant_a")
    p.add_argument("--rows-b", type=int, default=None, help="rows/day for tenant_b")
    p.add_argument("--rows-c", type=int, default=None, help="rows/day for tenant_c")
    p.add_argument("--base", type=str, default=None, help="output base dir (default $DATA_DIR or ./data)")
    return p.parse_args()


def main() -> None:
    args = _parse_args()
    rows = dict(DEFAULT_ROWS)
    if args.rows is not None:
        rows = {tid: args.rows for tid in rows}
    for tid, override in (("tenant_a", args.rows_a), ("tenant_b", args.rows_b), ("tenant_c", args.rows_c)):
        if override is not None:
            rows[tid] = override

    start = date.fromisoformat(args.date) if args.date else date.today()
    base = Path(args.base) if args.base else _base_dir()

    print(f"Generating synthetic data -> {base}  (days={args.days}, start={start})")
    written = generate(rows, args.days, start, base)

    per_day = sum(rows.values())
    total = sum(written.values())
    print(f"\nPer-tenant/day: {rows}")
    print(f"Collective rows/day: {per_day:,}  ({'>=' if per_day >= 50_000 else '<'} 50,000 target)")
    print(f"Total rows written across {args.days} day(s): {total:,}")


if __name__ == "__main__":
    main()
