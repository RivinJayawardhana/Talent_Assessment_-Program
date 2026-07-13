"""4.4 Host & supply-side analysis."""

from __future__ import annotations

import numpy as np
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from data import cities, query
from ui import PALETTE, city_filter, in_clause, interpretation

PX = dict(color_discrete_sequence=PALETTE)


def render() -> None:
    """Section 4.4: supply-side view — portfolio segmentation, professional-vs-
    casual pricing, superhost performance, and a Lorenz concentration curve."""
    st.header("4.4 Host & Supply-Side Analysis")
    picked = city_filter(cities())
    cin = in_clause(picked)

    st.caption("Note: `host_response_rate` / `host_acceptance_rate` exist in the source "
               "CSV but were not modelled into `dim_host`, so response-rate analysis is "
               "out of scope here. Superhost status stands in as the service-quality "
               "signal.")

    st.subheader("Host segmentation by portfolio size")
    seg = query(f"""
        SELECT CASE WHEN listings_in_scrape = 1 THEN '1 (single)'
                    WHEN listings_in_scrape <= 5 THEN '2-5'
                    WHEN listings_in_scrape <= 20 THEN '6-20'
                    ELSE '20+' END AS segment,
               count(*) AS hosts, sum(listings_in_scrape) AS listings
        FROM mart.host_concentration WHERE city_slug IN ({cin})
        GROUP BY 1
    """)
    order = ["1 (single)", "2-5", "6-20", "20+"]
    long = seg.melt("segment", ["hosts", "listings"], "measure", "count")
    fig = px.bar(long, x="segment", y="count", color="measure", barmode="group",
                 category_orders={"segment": order}, **PX)
    st.plotly_chart(fig, use_container_width=True)
    interpretation(
        "Single-listing hosts dominate the <i>host</i> count but a small band of "
        "multi-listing operators can own a large share of the <i>listings</i>. "
        "<b>The gap between the two bars in each segment is the commercialisation of "
        "the market</b> — where 'people renting a spare room' ends and 'businesses "
        "running hotels without the label' begins.")

    st.subheader("Professional vs. casual host pricing")
    pc = query(f"""
        WITH hp AS (SELECT host_key, count(*) n FROM warehouse.fact_listing_snapshot GROUP BY 1)
        SELECT CASE WHEN hp.n = 1 THEN 'casual (1 listing)'
                    ELSE 'professional (2+)' END AS host_type,
               q.price_per_night
        FROM warehouse.fact_listing_snapshot f
        JOIN hp USING (host_key)
        JOIN warehouse.fact_price_quote q
          ON q.scrape_key = f.scrape_key AND q.listing_key = f.listing_key
        JOIN warehouse.dim_scrape sc ON sc.scrape_key = f.scrape_key
        JOIN warehouse.dim_city c ON c.city_key = sc.city_key
        WHERE q.is_price_comparable AND c.city_slug IN ({cin})
    """)
    fig = px.box(pc, x="host_type", y="price_per_night", **PX)
    fig.update_traces(boxpoints=False)
    st.plotly_chart(fig, use_container_width=True)
    interpretation(
        "Professional operators typically price tighter and higher — they run yield "
        "management, casual hosts guess. <b>If the professional box sits clearly above, "
        "casual hosts are leaving money on the table</b> and the platform's pricing tools "
        "are where that gap gets closed. If they overlap, this market hasn't professionalised.")

    st.subheader("Superhost status vs. performance")
    sh = query(f"""
        SELECT CASE WHEN h.is_superhost THEN 'superhost' ELSE 'regular' END AS status,
               round(avg(f.review_scores_rating), 2) AS avg_rating,
               round(avg(f.reviews_per_month), 2) AS avg_reviews_per_month
        FROM warehouse.fact_listing_snapshot f
        JOIN warehouse.dim_host h USING (host_key)
        JOIN warehouse.dim_scrape sc USING (scrape_key)
        JOIN warehouse.dim_city c ON c.city_key = sc.city_key
        WHERE c.city_slug IN ({cin})
        GROUP BY 1
    """)
    st.dataframe(sh, use_container_width=True, hide_index=True)
    interpretation(
        "Superhosts should show both a higher rating and higher review velocity — the "
        "badge is meant to certify quality, and velocity is demand. <b>If superhosts get "
        "meaningfully more reviews per month, the badge is doing real work</b> (guests "
        "trust it, so it drives bookings), which is exactly why hosts chase it and why "
        "losing it hurts.")

    st.subheader("Market-supply concentration")
    hc = query(f"""
        SELECT listings_in_scrape FROM mart.host_concentration
        WHERE city_slug IN ({cin}) ORDER BY listings_in_scrape
    """)
    if not hc.empty:
        v = np.sort(hc["listings_in_scrape"].to_numpy())
        cum_listings = np.cumsum(v) / v.sum()
        cum_hosts = np.arange(1, len(v) + 1) / len(v)
        fig = go.Figure()
        fig.add_scatter(x=cum_hosts, y=cum_listings, mode="lines",
                        name="observed", line=dict(color=PALETTE[0]))
        fig.add_scatter(x=[0, 1], y=[0, 1], mode="lines", name="perfect equality",
                        line=dict(dash="dash", color="gray"))
        fig.update_layout(xaxis_title="cumulative share of hosts",
                          yaxis_title="cumulative share of listings")
        st.plotly_chart(fig, use_container_width=True)
        top10 = 1 - cum_listings[int(len(v) * 0.9)] if len(v) > 10 else float("nan")
        interpretation(
            f"The further the curve bows below the diagonal, the more concentrated supply "
            f"is. Here the top 10% of hosts control roughly "
            f"<b>{top10:.0%} of listings</b>. <b>That number is the headline for a "
            f"regulator</b>: it says how much of the market a handful of commercial "
            f"operators would move if they were restricted — and how exposed the platform "
            f"is to a few large accounts.")
