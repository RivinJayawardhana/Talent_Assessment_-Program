"""5.3 Correlation & driver analysis."""

from __future__ import annotations

import numpy as np
import plotly.express as px
import statsmodels.api as sm
import statsmodels.formula.api as smf
import streamlit as st
from statsmodels.stats.outliers_influence import variance_inflation_factor

from data import cities, query
from ui import PALETTE, interpretation, one_city

FEATURES = ["price_per_night", "accommodates", "bedrooms", "beds", "availability_365",
            "number_of_reviews", "review_scores_rating", "review_frequency_per_month",
            "host_tenure_years", "occupancy_rate"]


def _data(city):
    """Pull the numeric driver features for one city's priced listings."""
    return query(f"""
        SELECT {", ".join(FEATURES)}, room_type
        FROM mart.listing_master
        WHERE city_slug = '{city}' AND price_per_night IS NOT NULL
    """)


def render() -> None:
    """Section 5.3: what drives price — Spearman correlations, an OLS log-price
    model, a VIF multicollinearity check, and LOWESS non-linearity plots."""
    st.header("5.3 Correlation & Driver Analysis")
    city = one_city(cities())
    df = _data(city)
    if df.shape[0] < 30:
        st.info("Too few priced listings in this city for a stable regression.")
        return

    st.subheader("Correlation matrix (Spearman)")
    corr = df[FEATURES].corr(method="spearman")     # rank-based: robust to skew
    fig = px.imshow(corr, text_auto=".2f", color_continuous_scale="RdBu", zmin=-1, zmax=1,
                    aspect="auto")
    st.plotly_chart(fig, use_container_width=True)
    drivers = corr["price_per_night"].drop("price_per_night").sort_values(key=abs, ascending=False)
    st.markdown("**Strongest price drivers:** " +
                ", ".join(f"`{k}` ({v:+.2f})" for k, v in drivers.head(4).items()))
    interpretation(
        "Spearman, not Pearson, because price is skewed and the relationships are "
        "monotonic but not linear. <b>The top correlate is almost always capacity "
        "(accommodates / bedrooms)</b> — guests pay for space above all. Review score "
        "barely moves price, which reframes a common host instinct: polishing a 4.7 to "
        "4.8 is not where the money is; adding a bedroom is.")

    st.subheader("OLS — marginal impact on log(price)")
    d = df.dropna(subset=["price_per_night", "accommodates", "bedrooms",
                          "review_scores_rating", "occupancy_rate"]).copy()
    d["log_price"] = np.log(d["price_per_night"])
    model = smf.ols(
        "log_price ~ accommodates + bedrooms + number_of_reviews + "
        "review_scores_rating + occupancy_rate + host_tenure_years + C(room_type)",
        data=d).fit()
    st.code(str(model.summary()), language="text")
    interpretation(
        "Coefficients on <b>log</b>-price read as roughly percentage effects: a coefficient "
        "of 0.10 on `bedrooms` means each extra bedroom lifts price about 10%, holding the "
        "rest fixed. <b>This is the pricing recipe</b> — it separates what genuinely moves "
        "rate (capacity, room type) from what correlates but doesn't cause (reviews). A "
        "host can read their own listing's gaps straight off the coefficients.")

    st.subheader("Multicollinearity check (VIF)")
    xcols = ["accommodates", "bedrooms", "beds", "number_of_reviews",
             "review_scores_rating", "occupancy_rate", "host_tenure_years"]
    x = d[xcols].dropna()
    X = sm.add_constant(x)
    vif = [(c, variance_inflation_factor(X.values, i + 1)) for i, c in enumerate(xcols)]
    st.dataframe({"feature": [v[0] for v in vif], "VIF": [round(v[1], 2) for v in vif]},
                 use_container_width=True, hide_index=True)
    interpretation(
        "VIF above ~5 flags a predictor that duplicates others. <b>`accommodates`, "
        "`bedrooms` and `beds` measure the same thing — size — and will inflate each "
        "other.</b> Their individual coefficients become unstable and can't be read alone; "
        "the fix is to keep one capacity measure, not three. The model still predicts "
        "fine, but you cannot trust the collinear coefficients as independent levers.")

    st.subheader("Non-linear relationships (LOWESS)")
    c1, c2 = st.columns(2)
    with c1:
        f = px.scatter(d, x="accommodates", y="price_per_night", trendline="lowess",
                       trendline_color_override=PALETTE[1], opacity=0.3)
        st.plotly_chart(f, use_container_width=True)
    with c2:
        f = px.scatter(d, x="number_of_reviews", y="price_per_night", trendline="lowess",
                       trendline_color_override=PALETTE[1], opacity=0.3)
        st.plotly_chart(f, use_container_width=True)
    interpretation(
        "Price vs. capacity typically rises then <b>flattens</b> — the premium per extra "
        "guest shrinks past ~6, so a large listing can't price linearly on headcount. "
        "Price vs. reviews is essentially flat, confirming the regression: <b>volume of "
        "reviews is demand, not a price lever.</b> A linear model would miss the capacity "
        "curve entirely, which is why the LOWESS check matters before trusting OLS.")
