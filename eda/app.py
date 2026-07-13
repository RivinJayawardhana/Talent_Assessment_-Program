"""Inside Airbnb EDA — Streamlit UI over the DuckDB warehouse.

    pip install -r requirements.txt
    streamlit run eda/app.py            # from the project root

Read-only. If a pipeline run is holding the DB, point it at a snapshot:
    EDA_DB_PATH=lake/ia_view.duckdb streamlit run eda/app.py
"""

from __future__ import annotations

import streamlit as st

from data import has_marts
from sections import (assistant, distributions, drivers, effects, geographic,
                      hosts, hypotheses, multicity, overview, reviews, temporal)

st.set_page_config(page_title="Inside Airbnb — EDA", layout="wide")

SECTIONS = {
    "Overview": overview.render,
    "🤖 AI Analyst": assistant.render,
    "4.1 Distributions": distributions.render,
    "4.2 Geographic": geographic.render,
    "4.3 Temporal": temporal.render,
    "4.4 Hosts": hosts.render,
    "4.5 Reviews": reviews.render,
    "5.1 Hypothesis Testing": hypotheses.render,
    "5.2 CIs & Effect Sizes": effects.render,
    "5.3 Drivers & Regression": drivers.render,
    "5.4 Multi-City Comparisons": multicity.render,
}

st.sidebar.title("Inside Airbnb — EDA")
choice = st.sidebar.radio("Section", list(SECTIONS))
st.sidebar.divider()
st.sidebar.caption("Read-only views over the DuckDB warehouse.")

if not has_marts():
    st.header(choice)
    st.error("The `mart` views don't exist yet. Run the pipeline through "
             "`refresh_marts` (a successful scrape), then reload.")
    st.stop()

SECTIONS[choice]()
