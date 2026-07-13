FROM apache/airflow:2.6.0-python3.9

# The Airflow image needs ONLY the pipeline's runtime deps — installed inline,
# not from the merged root requirements.txt. That file also carries the EDA
# (streamlit) and agent (langchain) stacks; langchain-core needs pydantic>=2
# while Airflow 2.6 pins pydantic<2, so installing it here would break Airflow.
#
# Baked at build time (not per-container start) so the webserver and scheduler
# share one interpreter — both parse dags/ia_ingest_dag.py, so both need polars,
# duckdb and pyyaml or the DAG shows as a broken import in the UI.
RUN pip install --no-cache-dir \
    "polars>=1.0" \
    "duckdb>=1.0" \
    "pyarrow>=16.0" \
    "pyyaml>=6.0" \
    "rapidfuzz>=3.0"
