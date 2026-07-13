"""4.1 Summary statistics & distributions."""

from __future__ import annotations

import plotly.express as px
import streamlit as st

from data import cities, query
from ui import PALETTE, city_filter, in_clause, interpretation

PX = dict(color_discrete_sequence=PALETTE)


def render() -> None:
    """Section 4.1: descriptive stats plus the price, host-concentration,
    review-score and availability distributions, each with a business reading."""
    st.header("4.1 Summary Statistics & Distributions")
    picked = city_filter(cities())
    where = f"city_slug IN ({in_clause(picked)})"

    st.subheader("Descriptive statistics, by city")
    stats = query(f"""
        SELECT city_slug, currency, count(*) AS listings,
               round(median(price_per_night), 2) AS median_price,
               round(avg(price_per_night), 2)    AS mean_price,
               round(median(occupancy_rate), 3)  AS median_occupancy,
               round(avg(review_scores_rating), 2) AS avg_rating
        FROM mart.listing_master WHERE {where}
        GROUP BY city_slug, currency ORDER BY listings DESC
    """)
    st.dataframe(stats, use_container_width=True, hide_index=True)
    interpretation(
        "Mean price sits above the median in every market — the fingerprint of a "
        "right-skewed distribution, where a thin tail of premium listings drags the "
        "average up. <b>A host who prices to the mean is anchoring to a number most "
        "guests never search for.</b> Price to the median to compete for the bulk of "
        "demand; the platform should surface median, not mean, or it nudges new hosts "
        "to over-price.")

    st.subheader("Price distribution by room type")
    df = query(f"""
        SELECT city_slug, room_type, price_per_night
        FROM mart.listing_master
        WHERE {where} AND price_per_night IS NOT NULL AND room_type IS NOT NULL
    """)
    fig = px.box(df, x="room_type", y="price_per_night", color="city_slug", **PX)
    fig.update_traces(boxpoints=False)
    st.plotly_chart(fig, use_container_width=True)
    interpretation(
        "Entire homes command a clear premium over private rooms, and the boxes barely "
        "overlap — room type is the single strongest price lever a host controls. "
        "<b>For an investor, this is the buy signal:</b> a property convertible to an "
        "entire-home listing captures the top band; a spare private room competes in a "
        "thinner, lower one.")

    st.subheader("Listings per host — power-law dynamics")
    hosts = query(f"""
        SELECT listings_in_scrape FROM mart.host_concentration
        WHERE city_slug IN ({in_clause(picked)})
    """)
    fig = px.histogram(hosts, x="listings_in_scrape", nbins=40, **PX)
    fig.update_yaxes(type="log", title="hosts (log scale)")
    fig.update_xaxes(title="listings controlled by the host")
    st.plotly_chart(fig, use_container_width=True)
    interpretation(
        "The long, thin tail on a log axis is the tell-tale power law: the vast majority "
        "of hosts run one listing, while a handful operate dozens. <b>Those few are "
        "commercial operators, not residents renting a spare room.</b> A city regulator "
        "reads this as the share of housing removed from the long-term market; the "
        "platform reads it as the accounts whose churn moves supply.")

    st.subheader("Review score distribution — rating inflation")
    r = query(f"""
        SELECT review_scores_rating FROM mart.listing_master
        WHERE {where} AND review_scores_rating IS NOT NULL
    """)
    fig = px.histogram(r, x="review_scores_rating", nbins=30, **PX)
    fig.add_vline(x=r["review_scores_rating"].median(), line_dash="dash",
                  annotation_text="median")
    st.plotly_chart(fig, use_container_width=True)
    interpretation(
        "Scores pile up between 4.5 and 5.0 — almost nothing sits below 4. The scale is "
        "compressed, so a 4.6 is not 'good', it is <b>below average</b>. Guests can't "
        "differentiate on the headline number and must read the sub-scores; a host at "
        "4.7 is quietly in the bottom half and losing bookings they can't see.")

    st.subheader("Availability distribution (next 365 days)")
    a = query(f"""
        SELECT availability_365 FROM mart.listing_master
        WHERE {where} AND availability_365 IS NOT NULL
    """)
    fig = px.histogram(a, x="availability_365", nbins=40, **PX)
    st.plotly_chart(fig, use_container_width=True)
    interpretation(
        "The distribution is typically bimodal: a spike near 0 (booked-out or "
        "seasonally closed) and another near 365 (wide-open calendars). <b>The "
        "open-calendar spike is often not high demand but low — listings nobody books, "
        "or commercial inventory left permanently available.</b> Occupancy, not "
        "availability, is the real demand signal; read this chart alongside 4.3.")
