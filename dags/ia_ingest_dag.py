"""Airflow DAG: Inside Airbnb -> DuckDB star schema.

This file is a thin orchestration shell. All logic lives in `pipeline.tasks`,
which imports no Airflow, so the pipeline is testable without a scheduler.

Task graph
----------
    discover_available_scrapes
      -> filter_new_scrapes
      -> short_circuit_if_nothing_new            [ShortCircuit]  <- incremental gate
      -> TaskGroup per_scrape  (.expand over new (city, scrape_id) payloads)
           start_run
             -> land_and_raw                                     <- [DQ-1] [DQ-6]
             -> profile_raw                                      <- [DQ-5] [DQ-7]
             -> detect_duplicates      (deterministic + fuzzy; documents, never drops)
             -> validate_raw_contract
                  `-> emit_dq_report   [ALL_DONE]  runs even when the scrape is quarantined
             -> build_staged                                     <- [DQ-2] [DQ-3] [DQ-4]
             -> load_dimensions   (SCD2)
             -> load_facts        (max_active_tis_per_dag=1: DuckDB is single-writer)
             -> post_load_dq
             -> branch_on_dq_result                [Branch]
                  |-> rollback_scrape
                  `-> refresh_marts -> mark_scrape_success
      -> notify   [trigger_rule=ALL_DONE]

Why ShortCircuit vs Branch
--------------------------
`short_circuit_if_nothing_new` -- "nothing new" is a SUCCESS. It skips the ~40
downstream tasks and the DAG run goes green.

`branch_on_dq_result` -- BOTH paths do real work (rollback vs publish). A
short-circuit here would silently skip publication and leave a half-loaded
warehouse, which is precisely the failure mode we are guarding against.
"""

from __future__ import annotations

from dataclasses import replace

import pendulum
from airflow.decorators import task, task_group
from airflow.models.dag import DAG
from airflow.models.param import Param
from airflow.operators.python import ShortCircuitOperator, get_current_context
from airflow.utils.trigger_rule import TriggerRule

from pipeline import tasks as T
from pipeline.config import load_config

GROUP_ID = "per_scrape"


def _requested_cities() -> list[str] | None:
    """Which cities did this run ask for? None means every city in cities.yml.

    Trigger the DAG with a config of {"city": "asheville"} -- or a comma-separated
    list -- to process one city on demand. Onboarding a city is still a
    cities.yml change and nothing else; this only narrows what a given run
    touches. [DQ-7]
    """
    raw = (get_current_context()["params"].get("city") or "").strip()
    return [s.strip() for s in raw.split(",") if s.strip()] or None


def _cfg():
    """Per-run config. Every task loads its own -- tasks are separate processes.

    `bootstrap` auto-approves schema fingerprints nobody has seen before. It is
    a per-RUN decision, never a config-file default: leaving
    `approve_new_fingerprints: true` in cities.yml would silently accept any
    upstream column change forever, which is the failure [DQ-1] exists to stop.
    A fresh warehouse needs one bootstrap run, then never again.
    """
    cfg = load_config()
    if get_current_context()["params"].get("bootstrap"):
        cfg = replace(cfg, approve_new_fingerprints=True)
    return cfg

DEFAULT_ARGS = {
    "owner": "data-eng",
    "retries": 2,
    "retry_delay": pendulum.duration(minutes=5),
    "depends_on_past": False,
}


def _ctx(payload: dict) -> dict:
    """Stamp Airflow identifiers onto the ctx so every row we write to `meta`
    can be joined back to Airflow's own metadata DB. That single `airflow_run_id`
    is the bridge between the two stores."""
    ti = get_current_context()["ti"]
    return payload | {
        "airflow_run_id": ti.run_id,
        "map_index": ti.map_index,
        "dag_id": ti.dag_id,
    }


with DAG(
    dag_id="ia_ingest",
    description="Inside Airbnb multi-city ingest -> DuckDB star schema",
    schedule="@weekly",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,                 # scrapes are snapshots; there is no backfill window
    max_active_runs=1,             # DuckDB is single-writer
    default_args=DEFAULT_ARGS,
    tags=["inside-airbnb", "duckdb", "star-schema"],
    params={
        "city": Param(
            "", type="string",
            title="City slug (blank = all cities in cities.yml)",
            description="e.g. asheville, or albany,asheville. Must already exist "
                        "in config/cities.yml -- an unknown slug fails the run "
                        "rather than discovering nothing.",
        ),
        "bootstrap": Param(
            False, type="boolean",
            title="Auto-approve unseen schema fingerprints",
            description="First run against an empty warehouse only. The schema "
                        "registry lives in meta.schema_registry inside "
                        "lake/ia.duckdb, so deleting the warehouse means the "
                        "next run needs this. [DQ-1]",
        ),
    },
) as dag:

    # ---------------------------------------------------------------- discovery
    @task
    def discover_available_scrapes() -> list[dict]:
        """Downloads a remote city's drop into lake/downloads/ as a side effect,
        then enumerates what is on disk. Idempotent: a completed file is never
        re-fetched."""
        return T.discover_available_scrapes(_cfg(), city_slugs=_requested_cities())

    @task
    def filter_new_scrapes(discovered: list[dict]) -> list[dict]:
        """Anti-join against meta.scrape_run. Nothing already loaded moves a byte."""
        return T.filter_new_scrapes(discovered, _cfg())

    discovered = discover_available_scrapes()
    new_scrapes = filter_new_scrapes(discovered)

    gate = ShortCircuitOperator(
        task_id="short_circuit_if_nothing_new",
        python_callable=T.short_circuit_if_nothing_new,
        op_args=[new_scrapes],
        ignore_downstream_trigger_rules=True,
    )

    # -------------------------------------------------------- per-scrape group
    # Every task below is dynamically mapped. Onboarding a city is a two-line
    # append to cities.yml -- the task graph does not change. [DQ-7]
    @task_group(group_id=GROUP_ID)
    def per_scrape(payload: dict):

        @task
        def start_run(payload: dict) -> dict:
            return T.start_run(_ctx(payload), _cfg())

        @task
        def land_and_raw(ctx: dict) -> dict:
            """[DQ-1] entity resolved by column fingerprint, never by filename.
            [DQ-6] pyarrow/polars CSV reader; embedded newlines are recorded,
            not stumbled over."""
            return T.land_and_raw(ctx, _cfg())

        @task
        def profile_raw(ctx: dict) -> dict:
            """[DQ-5] all-null columns are RECORDED in meta.column_availability,
            never dropped here -- nullity is per-city."""
            return T.profile_raw(ctx, _cfg())

        @task
        def detect_duplicates(ctx: dict) -> dict:
            """Deterministic + fuzzy candidates -> meta.duplicate_candidate.
            Detection only: runs on RAW, before transform.dedupe collapses the
            exact key collisions it is meant to find."""
            return T.detect_duplicates(ctx, _cfg())

        @task
        def validate_raw_contract(ctx: dict) -> dict:
            """HARD failures raise -> the mapped instance fails -> rollback path."""
            return T.validate_raw_contract(ctx, _cfg())

        @task(trigger_rule=TriggerRule.ALL_DONE)
        def emit_dq_report(ctx: dict) -> dict:
            """The report for a QUARANTINED scrape is the one you need most, so
            this runs whether validate_raw_contract passed or raised. It takes
            its ctx from detect_duplicates -- upstream of the failure -- and
            reads meta, which validate_raw_contract writes before it raises."""
            return T.emit_dq_report(ctx, _cfg())

        @task
        def build_staged(ctx: dict) -> dict:
            """dedupe -> clean -> align_calendar_windows [DQ-4]
            -> enrich_price_quote [DQ-3] -> staged Parquet."""
            return T.build_staged(ctx, _cfg())

        @task
        def load_dimensions(ctx: dict) -> dict:
            return T.load_dimensions(ctx, _cfg())

        # DuckDB is single-writer: serialise the write step across mapped
        # instances. The expensive Polars work above stays parallel.
        @task(max_active_tis_per_dag=1)
        def load_facts(ctx: dict) -> dict:
            return T.load_facts(ctx, _cfg())

        @task
        def post_load_dq(ctx: dict) -> dict:
            return T.post_load_dq(ctx, _cfg())

        @task.branch
        def branch_on_dq_result(ctx: dict) -> str:
            """Both downstream paths do real work, so this is a Branch, not a
            ShortCircuit. Airflow resolves the returned id against the FULLY
            QUALIFIED task_id, hence the group prefix."""
            return T.branch_on_dq_result(ctx, prefix=f"{GROUP_ID}.")

        @task
        def rollback(ctx: dict) -> None:
            """DELETE ... WHERE scrape_key = :k. Blast radius is one scrape;
            every prior scrape is left exactly as it was. Then re-raises so the
            mapped instance is marked failed and on-call is paged."""
            T.rollback_scrape(ctx, _cfg())

        @task
        def refresh_marts(ctx: dict) -> dict:
            return T.refresh_marts(ctx, _cfg())

        @task
        def mark_scrape_success(ctx: dict) -> dict:
            """Writes status='SUCCESS' to meta.scrape_run -- which is exactly what
            `filter_new_scrapes` anti-joins against on the next run."""
            return T.mark_scrape_success(ctx, _cfg())

        ctx = start_run(payload)
        ctx = land_and_raw(ctx)
        ctx = profile_raw(ctx)
        profiled = detect_duplicates(ctx)
        ctx = validate_raw_contract(profiled)

        # Ordered after validation, fed from before it. ALL_DONE means a
        # quarantined scrape still writes its report.
        reported = emit_dq_report(profiled)
        ctx >> reported

        ctx = build_staged(ctx)
        ctx = load_dimensions(ctx)
        ctx = load_facts(ctx)
        ctx = post_load_dq(ctx)

        branch = branch_on_dq_result(ctx)
        rb = rollback(ctx)
        marts = refresh_marts(ctx)
        done = mark_scrape_success(marts)

        branch >> [rb, marts]
        marts >> done

    mapped = per_scrape.expand(payload=new_scrapes)

    # ------------------------------------------------------------------ notify
    @task(trigger_rule=TriggerRule.ALL_DONE)
    def notify() -> None:
        """Runs whether or not the mapped groups succeeded. In production this
        posts the run report (DQ warnings, column-availability deltas, canonical
        window) to Slack, and pages on HARD failures."""

    gate >> mapped >> notify()
