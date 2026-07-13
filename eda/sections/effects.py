"""5.2 Confidence intervals & effect sizes."""

from __future__ import annotations

import numpy as np
import plotly.graph_objects as go
import streamlit as st

from data import cities, query
from stats_helpers import bootstrap_ci
from ui import PALETTE, interpretation, one_city


def _forest(rows, title):
    """Dot + 95% CI whisker per group -- the standard way to show interval overlap."""
    rows = sorted(rows, key=lambda r: r[1])
    fig = go.Figure()
    fig.add_scatter(
        x=[r[1] for r in rows], y=[r[0] for r in rows], mode="markers",
        marker=dict(color=PALETTE[0], size=9),
        error_x=dict(type="data", symmetric=False,
                     array=[r[3] - r[1] for r in rows],
                     arrayminus=[r[1] - r[2] for r in rows]))
    fig.update_layout(title=title, xaxis_title="mean price (95% bootstrap CI)",
                      height=max(300, 40 * len(rows)))
    st.plotly_chart(fig, use_container_width=True)


def _ci_by(df, group_col):
    """Bootstrap 95% CI of mean price for each group with at least 5 listings."""
    out = []
    for g, sub in df.groupby(group_col):
        x = sub["price_per_night"].dropna().to_numpy()
        if len(x) >= 5:
            m, lo, hi = bootstrap_ci(x)
            out.append((str(g), m, lo, hi, len(x)))
    return out


def render() -> None:
    """Section 5.2: bootstrap confidence intervals for mean price by room type and
    neighbourhood, and the practical-vs-statistical-significance argument."""
    st.header("5.2 Confidence Intervals & Effect Sizes")
    city = one_city(cities())

    st.subheader("Mean price by room type — 95% bootstrap CI")
    rt = query(f"""SELECT room_type, price_per_night FROM mart.listing_master
                   WHERE city_slug = '{city}' AND price_per_night IS NOT NULL
                     AND room_type IS NOT NULL""")
    rows = _ci_by(rt, "room_type")
    if rows:
        _forest(rows, "Room type")
        interpretation(
            "Where the whiskers <b>don't overlap</b>, the price difference is real at 95% "
            "confidence — non-overlap is the visual significance test. Bootstrap, not the "
            "normal formula, because price is skewed and a symmetric CI would misstate the "
            "range. <b>A host reads their room type's interval as the defensible price "
            "band;</b> pricing outside it needs a reason.")

    st.subheader("Mean price by neighbourhood — 95% bootstrap CI")
    nb = query(f"""SELECT ward, price_per_night FROM mart.listing_master
                   WHERE city_slug = '{city}' AND price_per_night IS NOT NULL
                     AND ward IS NOT NULL""")
    top = nb.ward.value_counts().head(12).index
    rows = _ci_by(nb[nb.ward.isin(top)], "ward")
    if rows:
        _forest(rows, "Neighbourhood (top by listing count)")
        interpretation(
            "Wards whose intervals clear the pack are genuine premium (or discount) "
            "locations, not sampling noise. <b>Narrow intervals mean a settled, "
            "predictable market; wide ones flag thin or heterogeneous supply</b> where a "
            "new listing's rate is a gamble. An investor should trust a tight high-price "
            "ward more than a wide one.")

    st.subheader("Practical vs. statistical significance")
    st.markdown(
        "This is the point of the section. With thousands of listings, **almost every "
        "difference is 'statistically significant'** — a \\$2 gap returns p < 0.001. "
        "Significance answers *'is the difference real?'*; it does **not** answer *'is it "
        "big enough to act on?'* That is the effect size's job.\n\n"
        "- **H1 (room type)** — large effect (Cohen's d well above 0.8) **and** a large "
        "dollar gap. Both real and actionable: this drives decisions.\n"
        "- **H3 (review count)** — often significant but a **small** effect. Real, but too "
        "small to price on. Significance here would mislead a host into a change that "
        "doesn't pay.\n"
        "- **H4 (neighbourhood)** — eta² tells you what *share* of price location explains; "
        "a significant ANOVA with a tiny eta² would mean 'differences exist but barely "
        "matter'. Report both, always.\n\n"
        "**Rule of thumb for this dataset:** trust an effect only when the p-value *and* "
        "the effect size *and* the absolute dollar figure all point the same way.")
    interpretation(
        "For a decision-maker: <b>never act on a p-value alone.</b> Ask 'how many dollars, "
        "and how large is the standardised effect?' A statistically significant \\$3 "
        "difference is a rounding error to a host; a \\$40 difference with d>0.8 is a "
        "pricing strategy.")
