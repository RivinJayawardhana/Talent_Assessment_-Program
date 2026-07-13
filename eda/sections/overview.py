"""Landing page: pipeline health + what the warehouse holds."""

from __future__ import annotations

import streamlit as st

from data import query


def render() -> None:
    """Show ingestion-run status and headline warehouse totals (the landing page)."""
    st.header("Inside Airbnb → DuckDB — Project Overview")
    st.caption("A read-only lens over the warehouse. Every chart in this app reads the "
               "`mart` views, which already handle comparable-prices-only, the dense "
               "calendar window, and currency in the grain.")

    st.subheader("Ingestion runs")
    runs = query("""
        SELECT city_slug, scrape_id, status, n_listings, n_reviews,
               n_calendar_nights, started_at
        FROM meta.scrape_run ORDER BY started_at DESC
    """)
    st.dataframe(runs, use_container_width=True, hide_index=True)

    ok = int((runs["status"] == "SUCCESS").sum())
    c1, c2, c3 = st.columns(3)
    c1.metric("Successful scrapes", ok)
    totals = query("""
        SELECT (SELECT count(*) FROM mart.listing_master)              AS listings,
               (SELECT count(*) FROM warehouse.fact_calendar_night)    AS nights
    """).iloc[0]
    c2.metric("Listings in master", f"{int(totals.listings):,}")
    c3.metric("Calendar nights", f"{int(totals.nights):,}")

    st.info("Use the sidebar to move through sections 4.1–4.5. Each figure carries a "
            "plain-English business interpretation, as the brief requires.")
