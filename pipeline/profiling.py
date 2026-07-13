"""Column profiling.

Runs on the RAW zone (all columns String), so `min`/`max` are lexicographic.
That is intentional: the purpose here is nullity, cardinality and type
inference for the schema contract -- not statistics. Numeric stats belong to
the marts.

The `is_all_null` flag this produces is what drives column exposure at the
mart boundary. [DQ-5] [DQ-7]
"""

from __future__ import annotations

import re
from typing import Any

import polars as pl

INTERNAL_PREFIX = "_"

_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_INT = re.compile(r"^-?\d+$")
_FLOAT = re.compile(r"^-?\d+\.\d+$")
_MONEY = re.compile(r"^\$[\d,]+\.\d{2}$")


def infer_logical_type(sample: list[str]) -> str:
    if not sample:
        return "empty"
    if all(_DATE.match(s) for s in sample):
        return "date"
    if all(s in ("t", "f") for s in sample):
        return "boolean"
    if all(_MONEY.match(s) for s in sample):
        return "currency"
    if all(_INT.match(s) for s in sample):
        return "integer"
    if all(_INT.match(s) or _FLOAT.match(s) for s in sample):
        return "float"
    if all(s.startswith("[") for s in sample):
        return "json_array"
    if all(s.startswith("{") for s in sample):
        return "json_object"
    if all(s.startswith("http") for s in sample):
        return "url"
    return "string"


def profile_frame(df: pl.DataFrame, *, sample_n: int = 200,
                  sentinels: dict[str, tuple[str, ...]] | None = None) -> list[dict[str, Any]]:
    """Profile the RAW (verbatim) frame, but count per-column sentinel strings as
    null so `is_all_null` reflects reality.

    Without this, `host_verifications` -- 490 rows of the literal string "None" --
    profiles as a fully populated column and would be exposed in the city mart.
    With it, the raw Parquet stays byte-faithful and the METADATA tells the truth.
    """
    sentinels = sentinels or {}
    rows: list[dict[str, Any]] = []
    height = df.height or 1

    for col in df.columns:
        if col.startswith(INTERNAL_PREFIX):
            continue
        s = df[col]
        bad = sentinels.get(col)
        if bad:
            s = s.set(s.is_in(list(bad)), None)
        nulls = s.null_count()
        non_null = s.drop_nulls()
        sample = non_null.head(sample_n).cast(pl.String).to_list()

        rows.append({
            "column_name": col,
            "logical_type": infer_logical_type(sample),
            "null_pct": round(100.0 * nulls / height, 4),
            "n_distinct": int(non_null.n_unique()),
            "min_value": str(non_null.min()) if non_null.len() else None,
            "max_value": str(non_null.max()) if non_null.len() else None,
            "sample_value": (sample[0][:200] if sample else None),
        })
    return rows


def all_null_columns(profile: list[dict[str, Any]]) -> list[str]:
    """[DQ-5] Albany yields 14 of these in listings_detailed. They are reported,
    NOT dropped -- see module docstring in ingest.py."""
    return [r["column_name"] for r in profile if r["null_pct"] >= 100.0]


def null_pct_drift(current: list[dict[str, Any]],
                   previous: dict[str, float]) -> list[tuple[str, float, float]]:
    """Soft-fail signal: a column whose nullity moved sharply between scrapes."""
    out = []
    for r in current:
        prev = previous.get(r["column_name"])
        if prev is not None and abs(r["null_pct"] - prev) > 0:
            out.append((r["column_name"], prev, r["null_pct"]))
    return out
