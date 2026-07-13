"""4.3 Temporal & seasonal trends."""

from __future__ import annotations

import plotly.express as px
import streamlit as st

from data import cities, query
from ui import PALETTE, city_filter, in_clause, interpretation

PX = dict(color_discrete_sequence=PALETTE)


def render() -> None:
    """Section 4.3: availability seasonality, review-volume trend, host-tenure
    pricing and minimum-night policy over the year (price seasonality is absent
    by construction — DQ-2)."""
    st.header("4.3 Temporal & Seasonal Trends")
    picked = city_filter(cities())
    cin = in_clause(picked)

    st.warning(
        "**Price seasonality is not shown — and that is a finding, not an omission.** "
        "The calendar carries no price by construction (DQ-2); the only price in the "
        "source is a single booking quote per listing per scrape. Intra-year price "
        "movement simply is not in this data. Availability seasonality below is the "
        "calendar-derived answer to the same question.")

    st.subheader("Availability across the year")
    av = query(f"""
        SELECT city_slug, full_date,
               avg(CASE WHEN is_available THEN 1.0 ELSE 0 END) AS availability_rate
        FROM mart.availability WHERE city_slug IN ({cin})
        GROUP BY city_slug, full_date ORDER BY full_date
    """)
    fig = px.line(av, x="full_date", y="availability_rate", color="city_slug", **PX)
    st.plotly_chart(fig, use_container_width=True)
    interpretation(
        "Dips are when calendars fill — the high-demand windows — and peaks are slack "
        "periods. <b>A host should read the troughs as the dates to raise prices and the "
        "peaks as the dates to discount or set minimum-stay incentives.</b> A platform "
        "sees the same curve as when to run demand-generation campaigns.")

    st.subheader("Review volume over time — a booking-demand proxy")
    rv = query(f"""
        SELECT date_trunc('month', d.full_date) AS month, count(*) AS reviews
        FROM warehouse.fact_review r
        JOIN warehouse.dim_date d ON d.date_key = r.review_date_key
        JOIN warehouse.dim_city c ON c.city_key = r.city_key
        WHERE c.city_slug IN ({cin})
        GROUP BY 1 ORDER BY 1
    """)
    fig = px.area(rv, x="month", y="reviews", **PX)
    st.plotly_chart(fig, use_container_width=True)
    interpretation(
        "Roughly half of stays leave a review, so this curve is the closest proxy to "
        "booking volume the data offers. <b>A rising trend says the market is growing "
        "and supply should follow; a recent-months dip is usually the review lag</b> "
        "(guests review weeks after staying), not a real collapse — read the last ~2 "
        "months with caution.")

    st.subheader("Do newer hosts price differently?")
    ht = query(f"""
        SELECT CASE WHEN host_tenure_years < 2 THEN '0-2y'
                    WHEN host_tenure_years < 5 THEN '2-5y'
                    WHEN host_tenure_years < 10 THEN '5-10y'
                    ELSE '10y+' END AS tenure_band,
               price_per_night
        FROM mart.listing_master
        WHERE city_slug IN ({cin}) AND host_tenure_years IS NOT NULL
          AND price_per_night IS NOT NULL
    """)
    order = ["0-2y", "2-5y", "5-10y", "10y+"]
    fig = px.box(ht, x="tenure_band", y="price_per_night",
                 category_orders={"tenure_band": order}, **PX)
    fig.update_traces(boxpoints=False)
    st.plotly_chart(fig, use_container_width=True)
    interpretation(
        "If seasoned hosts price higher, experience is converting into pricing power — "
        "they have learned what the market bears. <b>If newcomers price higher, they are "
        "likely mispricing on optimism</b> and will discount once occupancy disappoints. "
        "For the platform, new-host pricing guidance is where onboarding should intervene.")

    st.subheader("Minimum-night policy across the year")
    mn = query(f"""
        SELECT date_trunc('month', d.full_date) AS month,
               median(cn.minimum_nights) AS median_min_nights
        FROM warehouse.fact_calendar_night cn
        JOIN warehouse.dim_date d ON d.date_key = cn.date_key
        JOIN warehouse.dim_scrape sc USING (scrape_key)
        JOIN warehouse.dim_city c ON c.city_key = sc.city_key
        WHERE c.city_slug IN ({cin}) AND cn.is_in_canonical_window
        GROUP BY 1 ORDER BY 1
    """)
    fig = px.line(mn, x="month", y="median_min_nights", markers=True, **PX)
    st.plotly_chart(fig, use_container_width=True)
    interpretation(
        "Spikes in the minimum-night floor around peak dates are revenue management — "
        "hosts forcing longer, higher-value stays when demand is strong. <b>A sustained "
        "high floor can also be regulatory arbitrage:</b> many cities exempt stays over "
        "28–30 nights from short-term-rental rules, so a jump to a 30-night minimum is "
        "often a host stepping around the law, not chasing demand.")
