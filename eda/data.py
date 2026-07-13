"""Read-only data access for the EDA app.

One connection, opened READ-ONLY, so the UI can never block or corrupt the
pipeline's warehouse. Queries hit the `mart` views, not the raw facts -- the
marts already encode the traps (comparable prices only, the dense calendar
window, currency in the grain), so a chart built on them cannot quietly average
euros into dollars or blend average-monthly quotes into a nightly mean.
"""

from __future__ import annotations

import os

import duckdb
import pandas as pd
import streamlit as st

# Point at a snapshot copy (EDA_DB_PATH=lake/ia_view.duckdb) if the scheduler is
# actively holding the live file -- DuckDB is single-writer and will refuse a
# second opener while a run is mid-write.
DB_PATH = os.environ.get("EDA_DB_PATH", "lake/ia.duckdb")


@st.cache_resource
def _con() -> duckdb.DuckDBPyConnection:
    try:
        return duckdb.connect(DB_PATH, read_only=True)
    except duckdb.Error as e:
        st.error(
            f"Could not open `{DB_PATH}` read-only.\n\n"
            f"DuckDB is single-writer. If an Airflow run is in flight, copy the "
            f"file and point the app at the copy:\n\n"
            f"`Copy-Item lake/ia.duckdb lake/ia_view.duckdb -Force`  then set "
            f"`EDA_DB_PATH=lake/ia_view.duckdb`.\n\n{e}")
        st.stop()


@st.cache_data(ttl=300)
def query(sql: str) -> pd.DataFrame:
    """Run SQL, return a DataFrame. Cached 5 min so re-renders don't re-hit disk.

    Uses an isolated cursor: the connection is shared (cache_resource) and
    Streamlit reruns can call it from different threads, so a per-call cursor
    keeps result-set state from clobbering across concurrent queries.
    """
    return _con().cursor().execute(sql).df()


def has_marts() -> bool:
    """False until refresh_marts has run at least once."""
    row = _con().cursor().execute(
        "SELECT count(*) FROM information_schema.tables "
        "WHERE table_schema='mart' AND table_name='listing_master'").fetchone()
    return bool(row) and row[0] > 0


def cities() -> list[str]:
    """List the city slugs present in the warehouse (for the sidebar selectors)."""
    return query("SELECT DISTINCT city_slug FROM mart.listing_master ORDER BY 1")["city_slug"].tolist()
