"""Statistics helpers for Section 5. One place for the effect-size maths and the
result card, so the section modules stay readable.

The recurring theme: Airbnb prices are heavily right-skewed and review scores are
ceiling-bounded at 5, so the parametric defaults (plain t-test, normal CI) are
the wrong tools. These helpers lean on log transforms, non-parametric tests, and
the bootstrap instead, and every reported p-value is paired with an effect size
-- because with thousands of listings, significance is cheap and effect is what
actually matters.
"""

from __future__ import annotations

import numpy as np
import streamlit as st

from ui import interpretation


# ------------------------------------------------------------------- effect sizes

def cohen_d(a: np.ndarray, b: np.ndarray) -> float:
    """Standardised mean difference, pooled SD. Report on log-price for skew."""
    a, b = np.asarray(a, float), np.asarray(b, float)
    na, nb = len(a), len(b)
    if na < 2 or nb < 2:
        return float("nan")
    pooled = np.sqrt(((na - 1) * a.var(ddof=1) + (nb - 1) * b.var(ddof=1)) / (na + nb - 2))
    return (a.mean() - b.mean()) / pooled if pooled else float("nan")


def cliffs_delta(a: np.ndarray, b: np.ndarray) -> float:
    """Non-parametric effect size in [-1, 1]; the right partner for Mann-Whitney."""
    a, b = np.asarray(a, float), np.asarray(b, float)
    if not len(a) or not len(b):
        return float("nan")
    # dominance via the U statistic, without an O(n*m) loop
    from scipy.stats import mannwhitneyu
    u, _ = mannwhitneyu(a, b, alternative="two-sided")
    return 2 * u / (len(a) * len(b)) - 1


def cohen_h(p1: float, p2: float) -> float:
    """Effect size for a difference in two proportions."""
    return 2 * np.arcsin(np.sqrt(p1)) - 2 * np.arcsin(np.sqrt(p2))


def eta_squared(groups: list[np.ndarray]) -> float:
    """Share of variance explained by group membership -- the ANOVA effect size."""
    allv = np.concatenate(groups)
    grand = allv.mean()
    ss_between = sum(len(g) * (g.mean() - grand) ** 2 for g in groups)
    ss_total = ((allv - grand) ** 2).sum()
    return ss_between / ss_total if ss_total else float("nan")


def bootstrap_ci(x: np.ndarray, *, stat=np.mean, n: int = 2000,
                 alpha: float = 0.05, seed: int = 0) -> tuple[float, float, float]:
    """Percentile bootstrap CI -- no normality assumption, which skew would break."""
    x = np.asarray(x, float)
    rng = np.random.default_rng(seed)
    boot = np.array([stat(rng.choice(x, len(x), replace=True)) for _ in range(n)])
    lo, hi = np.percentile(boot, [100 * alpha / 2, 100 * (1 - alpha / 2)])
    return float(stat(x)), float(lo), float(hi)


def magnitude(value: float, thresholds: tuple[float, float, float]) -> str:
    a = abs(value)
    s, m, l = thresholds
    return ("negligible" if a < s else "small" if a < m
            else "medium" if a < l else "large")


D_THRESH = (0.2, 0.5, 0.8)          # Cohen's d / h
DELTA_THRESH = (0.147, 0.33, 0.474)  # Cliff's delta
ETA_THRESH = (0.01, 0.06, 0.14)      # eta-squared


# ------------------------------------------------------------------- result card

def card(*, title, h0, h1, test, assumptions, statistic, p, effect_name,
         effect, effect_kind, business):
    """One hypothesis, fully reported: H0/H1, test, assumption check, statistic,
    p-value, effect size + magnitude, verdict, and the business reading."""
    thresh = {"d": D_THRESH, "delta": DELTA_THRESH, "eta": ETA_THRESH}[effect_kind]
    mag = magnitude(effect, thresh)
    reject = p < 0.05

    st.markdown(f"#### {title}")
    left, right = st.columns([3, 1])
    with left:
        st.markdown(
            f"**H₀:** {h0}  \n**H₁:** {h1}  \n"
            f"**Test:** {test}  \n**Assumptions:** {assumptions}")
    with right:
        st.metric("p-value", f"{p:.2e}")
        st.metric(effect_name, f"{effect:.3f}")
        st.metric("statistic", f"{statistic:.2f}")

    tag = "✅ reject H₀ (significant)" if reject else "➖ fail to reject H₀"
    st.markdown(f"**Result:** {tag} at α=0.05 — effect size is **{mag}**.")
    interpretation(business)
    st.divider()
