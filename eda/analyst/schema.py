"""Schema context for the LLM: the table/column catalogue + the domain traps.

Text-to-SQL is only as good as the schema description it's given. Two halves:
the *structure* (introspected live, so it can't drift from the database) and the
*semantics* (the traps this dataset hides, which no column name reveals). The
second half is what stops the model averaging euros into dollars or blending
average-monthly quotes into a nightly mean.
"""

from __future__ import annotations

from data import query

# The rules a competent analyst of THIS dataset knows. Lifted from the marts and
# DATA_DICTIONARY -- the model can't infer these from column names alone.
SEMANTICS = """\
Dialect: DuckDB SQL. Schemas: `mart` (query-ready views), `warehouse` (star
schema), `meta` (pipeline audit trail). Prefer the `mart` views -- they already
encode the rules below. Reach into `warehouse` only for columns the marts lack.

Domain rules you MUST respect:
- PRICE: use `price_per_night` from mart views, which already excludes ~10% of
  listings whose quote is an average-MONTHLY rate, not nightly (is_price_comparable).
  Never sum or average price from warehouse.fact_price_quote directly.
- CURRENCY: cities use different currencies (USD, EUR, ...) and are never
  converted. Any price aggregate MUST include `currency` in GROUP BY, or the
  number is meaningless. mart.listing_master and mart.nightly_price carry it.
- CALENDAR: warehouse.fact_calendar_night has NO price column, by design. Occupancy
  comes from mart.listing_occupancy (booked nights / canonical nights). Revenue
  is null unless the price is comparable.
- CALENDAR WINDOW: only aggregate calendar over is_in_canonical_window rows, or
  use mart.availability -- otherwise listings with offset date windows corrupt a
  GROUP BY date.
- KEY MART VIEWS: mart.listing_master (one enriched row per listing: price,
  occupancy, host_tenure_years, price_per_bedroom, room_type, ward, city_slug),
  mart.neighbourhood_agg (per-ward density/median price/rating), mart.outlier
  (IQR outliers), mart.host_concentration (per-host listing counts).

Output rules: return ONE read-only SELECT (or WITH ... SELECT). No INSERT/UPDATE/
DDL. Add a LIMIT (<= 200) unless the question is an aggregate. If the question
cannot be answered from this schema, return an empty sql and explain why."""


def _catalogue() -> str:
    """Live `schema.table(col, col, ...)` listing for the three schemas."""
    rows = query("""
        SELECT table_schema, table_name, column_name
        FROM information_schema.columns
        WHERE table_schema IN ('mart', 'warehouse', 'meta')
        ORDER BY table_schema, table_name, ordinal_position
    """)
    lines, current, cols = [], None, []
    for _, r in rows.iterrows():
        key = (r["table_schema"], r["table_name"])
        if key != current:
            if current:
                lines.append(f"{current[0]}.{current[1]}({', '.join(cols)})")
            current, cols = key, []
        cols.append(r["column_name"])
    if current:
        lines.append(f"{current[0]}.{current[1]}({', '.join(cols)})")
    return "\n".join(lines)


def context() -> str:
    return f"{SEMANTICS}\n\nTABLES:\n{_catalogue()}"
