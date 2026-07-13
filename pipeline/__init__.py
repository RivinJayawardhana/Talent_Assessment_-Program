"""Inside Airbnb -> DuckDB star schema pipeline.

Deliberately Airflow-free: `pipeline.tasks` holds one plain function per DAG
task, so the whole pipeline runs (and is tested) without an orchestrator.
`dags/ia_ingest_dag.py` is a thin shell that wires those functions together.
"""

__all__ = ["config", "fetch", "ingest", "meta", "profiling", "schema_registry",
           "tasks", "transform", "validate", "warehouse"]
