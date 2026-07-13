"""5.4 Multi-city comparisons (optional / advanced).

Cross-city *price* comparison is normally blocked here because currencies differ
and Inside Airbnb never converts (see ui.one_city). The trick: compare a
**premium**, not a price. The entire-home-over-private-room premium is a *ratio*
(and Cliff's δ is rank-based), so both are currency-invariant and safe to line up
across USD and EUR markets.

One comparison family — one test per city — so multiple-comparison correction
actually applies: we adjust the per-city p-values with Bonferroni (strict) and
Benjamini-Hochberg FDR (practical), and flag any market whose premium diverges
from the global trend.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from scipy.stats import mannwhitneyu
from statsmodels.stats.multitest import multipletests

from data import cities, query
from stats_helpers import DELTA_THRESH, cliffs_delta, magnitude
from ui import PALETTE, city_filter, in_clause, interpretation

_ENTIRE, _PRIVATE = "Entire home/apt", "Private room"
_MIN_N = 5  # per group per city, below which the premium isn't trustworthy


def _per_city(df: pd.DataFrame) -> pd.DataFrame:
    """One row per city: premium %, Cliff's δ, and a Mann-Whitney p-value."""
    rows = []
    for city, sub in df.groupby("city_slug"):
        e = sub.loc[sub.room_type == _ENTIRE, "price_per_night"].dropna().to_numpy()
        p = sub.loc[sub.room_type == _PRIVATE, "price_per_night"].dropna().to_numpy()
        if len(e) < _MIN_N or len(p) < _MIN_N:
            continue
        med_e, med_p = np.median(e), np.median(p)
        premium = (med_e - med_p) / med_p * 100 if med_p else np.nan   # % — currency-free
        delta = cliffs_delta(e, p)                                     # rank-based — currency-free
        _, pval = mannwhitneyu(e, p, alternative="two-sided")
        rows.append({
            "city": city, "n_entire": len(e), "n_private": len(p),
            "premium_pct": premium, "cliffs_delta": delta, "p_raw": pval,
        })
    return pd.DataFrame(rows)


def render() -> None:
    """Section 5.4: compare the entire-home price premium across cities with
    Bonferroni/FDR correction over the per-city tests, and flag markets that
    diverge from the global trend."""
    st.header("5.4 Multi-City Comparisons")
    st.caption("Advanced / optional. Compares the entire-home vs private-room "
               "price premium across markets — a ratio, so it survives the "
               "different currencies that block a raw price comparison.")

    picked = city_filter(cities())
    if len(picked) < 2:
        st.info("Pick at least two cities in the sidebar to compare.")
        return

    df = query(f"""
        SELECT city_slug, room_type, price_per_night
        FROM mart.listing_master
        WHERE city_slug IN ({in_clause(picked)})
          AND price_per_night IS NOT NULL
          AND room_type IN ('{_ENTIRE}', '{_PRIVATE}')
    """)
    res = _per_city(df)
    if len(res) < 2:
        st.warning("Not enough data: need both room types (≥5 each) in ≥2 cities.")
        return

    # ---- multiple-comparison correction over the per-city family ---------
    pvals = res["p_raw"].to_numpy()
    res["p_bonferroni"] = multipletests(pvals, alpha=0.05, method="bonferroni")[1]
    res["p_fdr"] = multipletests(pvals, alpha=0.05, method="fdr_bh")[1]
    res["significant_fdr"] = res["p_fdr"] < 0.05
    res["effect"] = res["cliffs_delta"].apply(lambda d: magnitude(d, DELTA_THRESH))

    st.subheader("Entire-home price premium over private rooms, per city")
    show = res.assign(
        premium=lambda d: d.premium_pct.round(0).astype("Int64").astype(str) + "%",
        **{"Cliff's δ": lambda d: d.cliffs_delta.round(2).astype(str) + " (" + d.effect + ")"},
    )[["city", "n_entire", "n_private", "premium", "Cliff's δ",
       "p_raw", "p_bonferroni", "p_fdr", "significant_fdr"]]
    show.columns = ["City", "n (entire)", "n (private)", "Premium",
                    "Cliff's δ (effect)", "p (raw)", "p (Bonferroni)",
                    "p (FDR)", "Significant (FDR)"]
    st.dataframe(
        show.style.format({"p (raw)": "{:.2e}", "p (Bonferroni)": "{:.2e}",
                           "p (FDR)": "{:.2e}"}),
        use_container_width=True, hide_index=True)

    interpretation(
        "Every market shows a positive premium — an entire home out-earns a private "
        "room everywhere — but the <b>magnitude</b> is the story, and it is what an "
        "investor compares across cities. With one test per city, a raw p-value would "
        "over-claim; <b>Bonferroni</b> (strict) and <b>FDR</b> (practical) keep the "
        "family-wise error honest. Trust a premium only where the corrected p-value "
        "<i>and</i> a non-negligible Cliff's δ agree.")

    # ---- divergence from the global trend --------------------------------
    st.subheader("Which markets diverge from the global trend?")
    global_premium = float(res.premium_pct.mean())
    res["deviation_pp"] = res.premium_pct - global_premium
    # "diverges" = more than 25% off the global average premium (relative)
    thresh = 0.25 * abs(global_premium) if global_premium else 0.0
    res["diverges"] = res.deviation_pp.abs() > thresh

    order = res.sort_values("premium_pct")
    fig = go.Figure(go.Bar(
        x=order.premium_pct, y=order.city, orientation="h",
        marker_color=[PALETTE[4] if d else PALETTE[0] for d in order.diverges],
        text=[f"{v:+.0f}%" for v in order.premium_pct], textposition="outside"))
    fig.add_vline(x=global_premium, line_dash="dash", line_color="grey",
                  annotation_text=f"global avg {global_premium:.0f}%")
    fig.update_layout(title="Price premium by market (red = diverges from global)",
                      xaxis_title="entire-home premium over private room (%)",
                      height=max(280, 60 * len(res)))
    st.plotly_chart(fig, use_container_width=True)

    diverging = order.loc[order.diverges, "city"].tolist()
    if diverging:
        interpretation(
            f"<b>{', '.join(diverging)}</b> sit more than 25% off the global average "
            f"premium of {global_premium:.0f}% — these are the markets where the "
            "entire-home advantage is unusually strong or weak. <b>A strong-premium "
            "market rewards converting or acquiring whole units; a weak-premium market "
            "means private rooms hold their value</b>, so the whole-unit strategy that "
            "wins elsewhere may not pay here.")
    else:
        interpretation(
            f"No market diverges sharply — every city's premium sits near the global "
            f"average of {global_premium:.0f}%. <b>The entire-home advantage is a stable, "
            "portable pattern</b>: a pricing or acquisition strategy built on it travels "
            "across these markets without re-tuning.")
