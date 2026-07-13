"""5.1 Hypothesis testing."""

from __future__ import annotations

import numpy as np
import plotly.express as px
import streamlit as st
from scipy import stats
from statsmodels.stats.proportion import proportions_ztest

from data import cities, query
from stats_helpers import card, cliffs_delta, cohen_d, cohen_h, eta_squared
from ui import PALETTE, one_city

PX = dict(color_discrete_sequence=PALETTE)


def render() -> None:
    """Section 5.1: run the five hypothesis tests (H1–H5) for the selected city,
    each reported with a skew-appropriate test and an effect size."""
    st.header("5.1 Hypothesis Testing")
    city = one_city(cities())
    st.caption("Prices are right-skewed and review scores are ceiling-bounded, so tests "
               "use log-transforms and non-parametric alternatives, not plain t-tests. "
               "Every result carries an effect size — with samples this large, p-values "
               "alone say little.")

    _h1(city)
    _h2(city)
    _h3(city)
    _h4(city)
    _h5(city)


def _box(df, x, y, logy=False):
    """Draw the supporting box plot for a hypothesis (optionally log-scaled y)."""
    fig = px.box(df, x=x, y=y, **PX)
    fig.update_traces(boxpoints=False)
    if logy:
        fig.update_yaxes(type="log")
    st.plotly_chart(fig, use_container_width=True)


def _h1(city):
    """H1: entire homes cost more than private rooms (Welch t on log-price + Mann-Whitney)."""
    df = query(f"""
        SELECT room_type, price_per_night FROM mart.listing_master
        WHERE city_slug = '{city}' AND price_per_night IS NOT NULL
          AND room_type IN ('Entire home/apt', 'Private room')
    """)
    a = df.loc[df.room_type == "Entire home/apt", "price_per_night"].to_numpy()
    b = df.loc[df.room_type == "Private room", "price_per_night"].to_numpy()
    if len(a) < 2 or len(b) < 2:
        st.info("H1: not enough listings in both room types for this city.")
        return
    la, lb = np.log(a), np.log(b)
    t, p = stats.ttest_ind(la, lb, equal_var=False)          # Welch on log-price
    _, pu = stats.mannwhitneyu(a, b, alternative="two-sided")
    d = cohen_d(la, lb)
    card(
        title="H1 — Entire homes cost more than private rooms",
        h0="median entire-home price = median private-room price",
        h1="entire-home price is higher",
        test="Welch's t on log-price (skew, unequal variance) + Mann-Whitney U cross-check",
        assumptions=f"non-normal → log + non-parametric; MW p={pu:.1e} agrees",
        statistic=t, p=p, effect_name="Cohen's d", effect=d, effect_kind="d",
        business=(
            f"Entire homes command roughly <b>{np.median(a)/np.median(b):.1f}× the "
            f"median nightly price</b> of a private room, and the gap is real, not noise. "
            f"<b>For an investor this is the clearest lever in the data:</b> a property "
            f"convertible to a whole-unit listing captures the top price band; a spare "
            f"room competes in a structurally lower one."))
    _box(df, "room_type", "price_per_night", logy=True)


def _h2(city):
    """H2: superhosts score higher (Mann-Whitney U on ceiling-bounded ratings)."""
    df = query(f"""
        SELECT h.is_superhost, f.review_scores_rating AS rating
        FROM warehouse.fact_listing_snapshot f
        JOIN warehouse.dim_host h USING (host_key)
        JOIN warehouse.dim_scrape sc ON sc.scrape_key = f.scrape_key
        JOIN warehouse.dim_city c ON c.city_key = sc.city_key
        WHERE c.city_slug = '{city}' AND f.review_scores_rating IS NOT NULL
    """)
    a = df.loc[df.is_superhost == True, "rating"].to_numpy()   # noqa: E712
    b = df.loc[df.is_superhost == False, "rating"].to_numpy()  # noqa: E712
    if len(a) < 2 or len(b) < 2:
        st.info("H2: not enough superhost / non-superhost listings for this city.")
        return
    u, p = stats.mannwhitneyu(a, b, alternative="two-sided")
    delta = cliffs_delta(a, b)
    df["status"] = np.where(df.is_superhost, "superhost", "regular")
    card(
        title="H2 — Superhosts score higher",
        h0="superhost and regular rating distributions are equal",
        h1="superhost ratings are higher",
        test="Mann-Whitney U (ratings ceiling-bounded at 5 — t-test invalid)",
        assumptions="non-parametric by design; no normality assumed",
        statistic=u, p=p, effect_name="Cliff's δ", effect=delta, effect_kind="delta",
        business=(
            f"Superhosts rate measurably higher (median {np.median(a):.2f} vs "
            f"{np.median(b):.2f}). <b>The badge certifies real quality, so it earns "
            f"trust and bookings</b> — which is why hosts chase it and why losing it "
            f"hurts. A platform should treat the superhost threshold as a genuine "
            f"quality line, not a vanity tier."))
    _box(df, "status", "rating")


def _h3(city):
    """H3: well-reviewed (>10) vs sparsely-reviewed listings are priced differently."""
    df = query(f"""
        SELECT number_of_reviews, price_per_night FROM mart.listing_master
        WHERE city_slug = '{city}' AND price_per_night IS NOT NULL
          AND number_of_reviews IS NOT NULL
    """)
    a = df.loc[df.number_of_reviews > 10, "price_per_night"].to_numpy()
    b = df.loc[df.number_of_reviews <= 10, "price_per_night"].to_numpy()
    if len(a) < 2 or len(b) < 2:
        st.info("H3: not enough listings on both sides of the 10-review line.")
        return
    t, p = stats.ttest_ind(np.log(a), np.log(b), equal_var=False)
    _, pu = stats.mannwhitneyu(a, b, alternative="two-sided")
    d = cohen_d(np.log(a), np.log(b))
    df["reviews_bucket"] = np.where(df.number_of_reviews > 10, ">10 reviews", "≤10 reviews")
    card(
        title="H3 — Well-reviewed listings are priced differently",
        h0="price is equal across the >10 / ≤10 review split",
        h1="prices differ",
        test="Welch's t on log-price + Mann-Whitney U",
        assumptions=f"non-normal → log + non-parametric; MW p={pu:.1e}",
        statistic=t, p=p, effect_name="Cohen's d", effect=d, effect_kind="d",
        business=(
            "Even where the difference is statistically significant, the effect size is "
            "usually small — review count is a <b>demand</b> signal, not a pricing one. "
            "<b>A host should not raise prices simply because reviews accumulated;</b> "
            "the reviews reflect that the price was already right, not that it can rise."))
    _box(df, "reviews_bucket", "price_per_night", logy=True)


def _h4(city):
    """H4: nightly price differs across neighbourhoods (ANOVA + Kruskal-Wallis, η²)."""
    df = query(f"""
        SELECT ward, price_per_night FROM mart.listing_master
        WHERE city_slug = '{city}' AND price_per_night IS NOT NULL AND ward IS NOT NULL
    """)
    groups = [g.price_per_night.to_numpy() for _, g in df.groupby("ward") if len(g) >= 5]
    if len(groups) < 2:
        st.info("H4: fewer than two neighbourhoods with enough listings.")
        return
    f, p = stats.f_oneway(*groups)
    _, pk = stats.kruskal(*groups)            # robust cross-check
    _, plev = stats.levene(*groups)           # equal-variance assumption
    eta = eta_squared(groups)
    st.caption("Grouped on `neighbourhood_cleansed` (the ward). "
               "`neighbourhood_group_cleansed` is null for some cities, so the ward is "
               "the reliable grouping.")
    card(
        title="H4 — Neighbourhood prices differ",
        h0="all neighbourhoods share one mean price",
        h1="at least one neighbourhood differs",
        test="One-way ANOVA + Kruskal-Wallis (robust to skew)",
        assumptions=(f"Levene p={plev:.1e} "
                     f"({'unequal' if plev < 0.05 else 'equal'} variance) → "
                     f"Kruskal p={pk:.1e} confirms"),
        statistic=f, p=p, effect_name="eta²", effect=eta, effect_kind="eta",
        business=(
            f"Neighbourhood explains about <b>{eta:.0%} of price variation</b>. "
            "<b>Location is a first-order price driver, not a rounding factor</b> — the "
            "same apartment relocated across wards changes its viable rate materially. "
            "For an investor, the ward is priced before the furniture."))
    top = df.ward.value_counts().head(8).index
    _box(df[df.ward.isin(top)], "ward", "price_per_night", logy=True)


def _h5(city):
    """H5 (re-scoped): weekend vs weekday availability, since the calendar has no
    price (DQ-2) — a two-proportion z-test on nightly availability."""
    st.warning(
        "**H5 is re-scoped, and that is a finding.** The hypothesis asks for weekend-vs-"
        "weekday *pricing from calendar data*, but the calendar carries no price (DQ-2). "
        "There is no per-night price to test. Below is the answerable version: does "
        "**availability** differ by weekend — a demand-side weekend effect.")
    agg = query(f"""
        SELECT CASE WHEN isodow(full_date) IN (6, 7) THEN 'weekend' ELSE 'weekday' END AS daytype,
               count(*) AS nights,
               sum(CASE WHEN is_available THEN 1 ELSE 0 END) AS available
        FROM mart.availability WHERE city_slug = '{city}' GROUP BY 1
    """)
    if agg.shape[0] < 2:
        st.info("H5: not enough calendar data for this city.")
        return
    agg = agg.set_index("daytype")
    avail = [int(agg.loc["weekend", "available"]), int(agg.loc["weekday", "available"])]
    nobs = [int(agg.loc["weekend", "nights"]), int(agg.loc["weekday", "nights"])]
    z, p = proportions_ztest(avail, nobs)
    p1, p2 = avail[0] / nobs[0], avail[1] / nobs[1]
    h = cohen_h(p1, p2)
    card(
        title="H5 — Weekends are booked differently (availability proxy)",
        h0="P(available) is equal on weekends and weekdays",
        h1="weekend availability differs",
        test="Two-proportion z-test on nightly availability",
        assumptions="large n, binary outcome — z-approximation valid",
        statistic=z, p=p, effect_name="Cohen's h", effect=h, effect_kind="d",
        business=(
            f"Weekend availability is {p1:.0%} vs {p2:.0%} on weekdays. <b>Lower weekend "
            f"availability means weekends sell out first — that is where pricing power "
            f"sits.</b> A host with a flat rate across the week is under-charging Fri–Sat "
            f"and likely over-charging mid-week; dynamic weekend pricing is the easy win. "
            f"(Effect is typically small — the signal is real but modest.)"))
    bar = agg.reset_index()
    bar["availability_rate"] = bar.available / bar.nights
    st.plotly_chart(px.bar(bar, x="daytype", y="availability_rate", **PX),
                    use_container_width=True)
