"""4.5 Review & demand-side analysis."""

from __future__ import annotations

import plotly.express as px
import streamlit as st

from data import cities, query
from ui import PALETTE, city_filter, in_clause, interpretation

PX = dict(color_discrete_sequence=PALETTE)


def render() -> None:
    """Section 4.5: demand-side review analysis — review count vs score vs price,
    review-frequency demand proxy, high-demand/low-satisfaction outliers, and the
    satisfaction sub-dimensions."""
    st.header("4.5 Review & Demand-Side Analysis")
    picked = city_filter(cities())
    cin = in_clause(picked)

    st.subheader("Review count vs. score vs. price")
    sc = query(f"""
        SELECT number_of_reviews, review_scores_rating, price_per_night, room_type
        FROM mart.listing_master
        WHERE city_slug IN ({cin}) AND number_of_reviews > 0
          AND review_scores_rating IS NOT NULL AND price_per_night IS NOT NULL
    """)
    fig = px.scatter(sc, x="number_of_reviews", y="review_scores_rating",
                     color="price_per_night", color_continuous_scale="Viridis",
                     opacity=0.5)
    fig.update_xaxes(title="number of reviews (demand)").update_yaxes(title="rating")
    st.plotly_chart(fig, use_container_width=True)
    interpretation(
        "The dense cloud is high-review, high-score listings — proven inventory. Price "
        "(colour) rarely tracks either axis cleanly: <b>guests do not pay more for a "
        "slightly higher rating, and cheap listings are not the busiest.</b> Demand is "
        "driven by fit and location, not by shaving a rating from 4.7 to 4.8 — a host "
        "chasing the last tenth of a star is optimising the wrong number.")

    st.subheader("Review frequency vs. price")
    rf = query(f"""
        SELECT review_frequency_per_month, price_per_night, room_type
        FROM mart.listing_master
        WHERE city_slug IN ({cin}) AND review_frequency_per_month IS NOT NULL
          AND price_per_night IS NOT NULL
    """)
    fig = px.scatter(rf, x="price_per_night", y="review_frequency_per_month",
                     color="room_type", opacity=0.5, **PX)
    fig.update_yaxes(title="reviews / month (booking proxy)")
    st.plotly_chart(fig, use_container_width=True)
    interpretation(
        "Review frequency is the sharpest demand proxy in the data — reviews accrue only "
        "after stays. <b>A downward tilt is the demand curve made visible:</b> cheaper "
        "listings turn over faster. A host sitting at high price and near-zero frequency "
        "is priced out of the market and doesn't know it; that quadrant is where a "
        "price-cut recommendation pays for itself.")

    st.subheader("High demand, low satisfaction")
    hl = query(f"""
        WITH t AS (SELECT quantile_cont(number_of_reviews, 0.75) q FROM mart.listing_master)
        SELECT city_slug, listing_id, name, room_type,
               number_of_reviews, review_scores_rating, price_per_night
        FROM mart.listing_master, t
        WHERE city_slug IN ({cin}) AND number_of_reviews >= t.q
          AND review_scores_rating IS NOT NULL AND review_scores_rating <= 4.5
        ORDER BY number_of_reviews DESC LIMIT 25
    """)
    st.dataframe(hl, use_container_width=True, hide_index=True)
    interpretation(
        "These sell heavily <i>despite</i> below-average scores — high volume, low "
        "satisfaction. <b>That combination is almost always location or price beating "
        "quality:</b> a cheap, well-placed listing people book anyway and grumble about. "
        "For the platform they are a churn and complaint risk; for a competitor they are "
        "the clearest opening — same location, better experience, take the demand.")

    st.subheader("Where satisfaction is won and lost")
    sub = query(f"""
        SELECT round(avg(f.review_scores_cleanliness), 2)   AS cleanliness,
               round(avg(f.review_scores_location), 2)      AS location,
               round(avg(f.review_scores_communication), 2) AS communication,
               round(avg(f.review_scores_checkin), 2)       AS checkin,
               round(avg(f.review_scores_accuracy), 2)      AS accuracy,
               round(avg(f.review_scores_value), 2)         AS value
        FROM warehouse.fact_listing_snapshot f
        JOIN warehouse.dim_scrape sc USING (scrape_key)
        JOIN warehouse.dim_city c ON c.city_key = sc.city_key
        WHERE c.city_slug IN ({cin})
    """)
    long = sub.melt(var_name="dimension", value_name="avg_score").sort_values("avg_score")
    fig = px.bar(long, x="avg_score", y="dimension", orientation="h", **PX)
    fig.update_xaxes(range=[long["avg_score"].min() - 0.1, 5.0])
    st.plotly_chart(fig, use_container_width=True)
    interpretation(
        "Location and check-in usually top out near 5 while <b>value</b> sits lowest — "
        "guests feel the price most. <b>The lowest sub-score is the market's shared "
        "weakness and a host's cheapest win:</b> if 'value' lags, a small price cut or an "
        "added amenity moves the dimension guests weight most, for less than chasing a "
        "cleanliness score that is already near the ceiling.")
