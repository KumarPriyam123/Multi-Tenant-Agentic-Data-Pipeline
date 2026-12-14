"""Row-level and schema validation for pipeline data.

Returns (good_rows, bad_rows). Bad rows go to quarantine or raise,
depending on on_violation setting.
"""
from __future__ import annotations

from typing import Any

import pandas as pd


def check(
    df: pd.DataFrame, validate_config: dict[str, Any]
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Apply validation rules. Return (good, bad).

    on_violation="quarantine" (default): bad rows split out but run continues.
    on_violation="fail": raises ValueError on first bad batch.
    """
    schema = validate_config.get("schema", {})
    on_violation = validate_config.get("on_violation", "quarantine")

    bad_mask = pd.Series(False, index=df.index)

    for col, rules in schema.items():
        if col not in df.columns:
            if rules.get("required"):
                bad_mask[:] = True
            continue

        col_type = rules.get("type", "")

        if rules.get("required"):
            bad_mask |= df[col].isna()

        if col_type in ("float", "int", "number", "integer"):
            # CSV columns with a single malformed field can arrive entirely
            # as text. Compare a numeric view and keep the source rows intact.
            values = pd.to_numeric(df[col], errors="coerce")
            invalid = values.isna() | values.isin([float("inf"), float("-inf")])
            if col_type in ("int", "integer"):
                invalid |= values.mod(1).ne(0)
            if "min" in rules:
                invalid |= values.lt(rules["min"])
            if "max" in rules:
                invalid |= values.gt(rules["max"])
            # Only original nulls qualify for the optional-field exemption.
            bad_mask |= df[col].notna() & invalid

    bad = df[bad_mask].copy()
    good = df[~bad_mask].copy()

    if on_violation == "fail" and len(bad):
        raise ValueError(
            f"Validation failed: {len(bad)} bad rows. First offender: "
            f"{bad.iloc[0].to_dict()}"
        )

    return good, bad
