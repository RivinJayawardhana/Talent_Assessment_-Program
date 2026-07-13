"""Shared UI helpers. One consistent look, and the interpretation contract."""

from __future__ import annotations

import streamlit as st

# One palette across every chart so the app reads as a single system.
PALETTE = ["#4C78A8", "#F58518", "#54A24B", "#B279A2", "#E45756", "#72B7B2"]


def interpretation(text: str) -> None:
    """The business reading every chart in this app must carry.

    The brief is explicit: do not stop at "the distribution is right-skewed".
    Say what it means for a host / operator / investor and what it motivates.
    This box is where that sentence goes, next to every figure.
    """
    st.markdown(
        f"<div style='border-left:3px solid #4C78A8; padding:0.4rem 0.9rem; "
        f"margin:0.2rem 0 1.2rem; background:rgba(76,120,168,0.06);'>"
        f"<b>📊 Business interpretation</b><br>{text}</div>",
        unsafe_allow_html=True)


def city_filter(cities: list[str]) -> list[str]:
    """Sidebar multiselect; empty selection means all cities."""
    picked = st.sidebar.multiselect("Cities", cities, default=cities)
    return picked or cities


def in_clause(values: list[str]) -> str:
    """Safe IN (...) for a list of known slugs (from our own config, not input)."""
    return ", ".join("'" + v.replace("'", "''") + "'" for v in values)


def one_city(cities: list[str]) -> str:
    """Single-city selector. Price tests must not pool cities -- Albany quotes
    USD and a euro city EUR, and Inside Airbnb never converts, so a pooled price
    comparison is meaningless."""
    return st.sidebar.selectbox("City (price tests run per-city — currencies must not mix)",
                                cities)
