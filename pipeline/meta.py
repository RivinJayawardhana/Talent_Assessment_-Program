"""Metadata & lineage store (DuckDB schema `meta`).

Split of responsibility:
  * Airflow's own metadata DB owns task state, run_id, try_number, duration.
    We never duplicate it; we store `airflow_run_id` as the join key.
  * These tables own dataset-level facts: what file, what hash, what schema,
    what rows, what rules, what produced what. They are append-only and are
    never purged, because Airflow's DB *is* purged and the audit trail must
    outlive the logs.
"""

from __future__ import annotations

import json
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

import duckdb

DDL = """
CREATE SCHEMA IF NOT EXISTS meta;

CREATE TABLE IF NOT EXISTS meta.scrape_run (
    scrape_run_id           VARCHAR PRIMARY KEY,
    city_slug               VARCHAR NOT NULL,
    scrape_id               BIGINT  NOT NULL,
    airflow_dag_id          VARCHAR,
    airflow_run_id          VARCHAR,          -- bridge to Airflow metadata DB
    map_index               INTEGER,          -- which .expand() instance
    status                  VARCHAR NOT NULL, -- RUNNING|SUCCESS|FAILED|QUARANTINED
    started_at              TIMESTAMP,
    ended_at                TIMESTAMP,
    canonical_window_start  DATE,             -- [DQ-4] persisted, not recomputed
    canonical_window_end    DATE,
    n_listings              BIGINT,
    n_reviews               BIGINT,
    n_calendar_nights       BIGINT,
    code_version            VARCHAR
);

CREATE TABLE IF NOT EXISTS meta.file_ingest (
    file_ingest_id      VARCHAR PRIMARY KEY,
    scrape_run_id       VARCHAR NOT NULL,
    source_filename     VARCHAR NOT NULL,  -- 'listings(detailed).csv' -- recorded, NEVER trusted
    entity              VARCHAR NOT NULL,  -- 'listings_summary'       -- resolved by fingerprint
    schema_fingerprint  VARCHAR NOT NULL,  -- [DQ-1]
    n_columns           INTEGER,
    sha256              VARCHAR NOT NULL,  -- idempotency + verify_checksum
    byte_size           BIGINT,
    n_records           BIGINT,            -- from the CSV parser
    n_physical_lines    BIGINT,            -- [DQ-6] LF bytes; delta vs n_records = embedded newlines
    n_bare_cr           BIGINT,            -- [DQ-6] count of lone CR bytes inside quoted fields
    landed_uri          VARCHAR,
    ingested_at         TIMESTAMP
);

-- Every schema variant we have ever agreed to accept. [DQ-1] [DQ-7]
CREATE TABLE IF NOT EXISTS meta.schema_registry (
    schema_fingerprint  VARCHAR PRIMARY KEY,
    entity              VARCHAR NOT NULL,
    n_columns           INTEGER,
    column_names        VARCHAR[],
    first_seen_scrape   BIGINT,
    approved_by         VARCHAR,
    approved_at         TIMESTAMP
);

CREATE TABLE IF NOT EXISTS meta.column_profile (
    scrape_run_id VARCHAR, entity VARCHAR, column_name VARCHAR,
    logical_type  VARCHAR, null_pct DOUBLE, n_distinct BIGINT,
    min_value VARCHAR, max_value VARCHAR, sample_value VARCHAR,
    PRIMARY KEY (scrape_run_id, entity, column_name)
);

-- Answers "is this column usable for this city?" [DQ-5] [DQ-7]
CREATE TABLE IF NOT EXISTS meta.column_availability (
    city_slug VARCHAR, entity VARCHAR, column_name VARCHAR,
    latest_scrape_id BIGINT,
    is_present  BOOLEAN,   -- exists in this city's schema at all
    is_all_null BOOLEAN,   -- present but 100% null (Albany: license, host_since, ...)
    null_pct    DOUBLE,
    PRIMARY KEY (city_slug, entity, column_name)
);

CREATE TABLE IF NOT EXISTS meta.dq_result (
    dq_result_id VARCHAR PRIMARY KEY,
    scrape_run_id VARCHAR, rule_id VARCHAR, entity VARCHAR, column_name VARCHAR,
    severity VARCHAR,   -- HARD | SOFT
    status   VARCHAR,   -- PASS | FAIL | WARN
    observed_value VARCHAR, expected_value VARCHAR,
    n_failing_rows BIGINT, checked_at TIMESTAMP
);

-- Duplicate detection is not deduplication. `transform.dedupe` collapses exact
-- key collisions on the way to `staged`; this table is the record of what was
-- found, including the fuzzy candidates nothing acts on. Append-only.
CREATE TABLE IF NOT EXISTS meta.duplicate_candidate (
    duplicate_id  VARCHAR PRIMARY KEY,
    scrape_run_id VARCHAR NOT NULL,
    entity        VARCHAR NOT NULL,
    method        VARCHAR NOT NULL,  -- exact_key|exact_content|fuzzy_strict|fuzzy_same_host
    left_key      VARCHAR NOT NULL,
    right_key     VARCHAR NOT NULL,
    score         DOUBLE,            -- 100 for deterministic; 0..100 for fuzzy
    distance_m    DOUBLE,            -- great-circle metres, null where meaningless
    evidence      VARCHAR,           -- why: the two names, or the column count
    detected_at   TIMESTAMP
);

CREATE TABLE IF NOT EXISTS meta.reject (
    reject_id VARCHAR PRIMARY KEY,
    scrape_run_id VARCHAR, entity VARCHAR, rule_id VARCHAR,
    raw_row VARCHAR, rejected_at TIMESTAMP
);

-- Lineage edge list: one row per (output, input) pair per task execution.
CREATE TABLE IF NOT EXISTS meta.table_lineage (
    lineage_id     VARCHAR PRIMARY KEY,
    scrape_run_id  VARCHAR,
    airflow_run_id VARCHAR,
    task_id        VARCHAR,
    map_index      INTEGER,
    output_dataset VARCHAR,   -- 'warehouse.fact_price_quote'
    input_dataset  VARCHAR,   -- 'staged.listings_enriched'
    transform_kind VARCHAR,   -- ingest|dedupe|clean|align|enrich|dim_upsert|fact_load
    code_version   VARCHAR,   -- git sha of the DAG repo
    n_rows_in BIGINT, n_rows_out BIGINT,
    executed_at TIMESTAMP
);
"""


def _utcnow() -> datetime:
    """Naive UTC.

    `datetime.utcnow()` is deprecated, and `datetime.UTC` does not exist on the
    Python 3.9 in the Airflow image -- so neither of the obvious replacements is
    portable here. Every `meta` timestamp column is a DuckDB TIMESTAMP, which is
    naive, so the tzinfo is stripped rather than stored. Same idiom as
    `ingest.write_raw`'s `_ingest_ts`.
    """
    return datetime.now(timezone.utc).replace(tzinfo=None)


def new_id() -> str:
    return str(uuid.uuid4())


def connect(db_path: str | Path, *, read_only: bool = False) -> duckdb.DuckDBPyConnection:
    db_path = Path(db_path)
    db_path.parent.mkdir(parents=True, exist_ok=True)
    return duckdb.connect(str(db_path), read_only=read_only)


def init_meta(con: duckdb.DuckDBPyConnection) -> None:
    con.execute(DDL)


@contextmanager
def transaction(con: duckdb.DuckDBPyConnection) -> Iterator[None]:
    con.execute("BEGIN TRANSACTION")
    try:
        yield
    except Exception:
        con.execute("ROLLBACK")
        raise
    con.execute("COMMIT")


# ---------------------------------------------------------------- incremental gates

def is_scrape_loaded(con: duckdb.DuckDBPyConnection, city_slug: str, scrape_id: int) -> bool:
    """The primary incremental gate. Read by `filter_new_scrapes`."""
    row = con.execute(
        "SELECT 1 FROM meta.scrape_run "
        "WHERE city_slug = ? AND scrape_id = ? AND status = 'SUCCESS' LIMIT 1",
        [city_slug, scrape_id],
    ).fetchone()
    return row is not None


def is_sha_seen(con: duckdb.DuckDBPyConnection, sha256: str) -> bool:
    """File-level gate. Guards against the source republishing an identical file."""
    row = con.execute(
        "SELECT 1 FROM meta.file_ingest f JOIN meta.scrape_run r USING (scrape_run_id) "
        "WHERE f.sha256 = ? AND r.status = 'SUCCESS' LIMIT 1",
        [sha256],
    ).fetchone()
    return row is not None


# ---------------------------------------------------------------- schema registry

def check_or_register_fingerprint(
    con: duckdb.DuckDBPyConnection,
    *,
    schema_fingerprint: str,
    entity: str,
    columns: tuple[str, ...],
    scrape_id: int,
    approve_new: bool,
    approved_by: str = "pipeline:auto",
) -> None:
    """[DQ-1] Unknown fingerprint halts the DAG unless explicitly approved."""
    known = con.execute(
        "SELECT entity FROM meta.schema_registry WHERE schema_fingerprint = ?",
        [schema_fingerprint],
    ).fetchone()

    if known is None:
        if not approve_new:
            raise RuntimeError(
                f"Unapproved schema fingerprint {schema_fingerprint} for entity {entity!r} "
                f"({len(columns)} columns). A human must approve it in meta.schema_registry "
                "before this scrape can load. Re-run with approve_new_fingerprints=true "
                "only after reviewing the column diff."
            )
        con.execute(
            "INSERT INTO meta.schema_registry VALUES (?, ?, ?, ?, ?, ?, ?)",
            [schema_fingerprint, entity, len(columns), list(columns),
             scrape_id, approved_by, _utcnow()],
        )
        return

    if known[0] != entity:
        raise RuntimeError(
            f"Fingerprint {schema_fingerprint} is registered as {known[0]!r} "
            f"but resolved to {entity!r} this run. Refusing to load."
        )


# ---------------------------------------------------------------- writers

def start_scrape_run(
    con: duckdb.DuckDBPyConnection,
    *,
    city_slug: str,
    scrape_id: int,
    airflow_dag_id: str | None,
    airflow_run_id: str | None,
    map_index: int | None,
    code_version: str,
) -> str:
    run_id = new_id()
    con.execute(
        "INSERT INTO meta.scrape_run "
        "(scrape_run_id, city_slug, scrape_id, airflow_dag_id, airflow_run_id, map_index, "
        " status, started_at, code_version) "
        "VALUES (?, ?, ?, ?, ?, ?, 'RUNNING', ?, ?)",
        [run_id, city_slug, scrape_id, airflow_dag_id, airflow_run_id, map_index,
         _utcnow(), code_version],
    )
    return run_id


def finish_scrape_run(
    con: duckdb.DuckDBPyConnection,
    scrape_run_id: str,
    *,
    status: str,
    canonical_window: tuple[str, str] | None = None,
    counts: dict[str, int] | None = None,
) -> None:
    counts = counts or {}
    cw = canonical_window or (None, None)
    con.execute(
        "UPDATE meta.scrape_run SET status = ?, ended_at = ?, "
        "canonical_window_start = ?, canonical_window_end = ?, "
        "n_listings = ?, n_reviews = ?, n_calendar_nights = ? "
        "WHERE scrape_run_id = ?",
        [status, _utcnow(), cw[0], cw[1],
         counts.get("n_listings"), counts.get("n_reviews"),
         counts.get("n_calendar_nights"), scrape_run_id],
    )


def record_file_ingest(con: duckdb.DuckDBPyConnection, **kw: Any) -> str:
    fid = new_id()
    con.execute(
        "INSERT INTO meta.file_ingest VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [fid, kw["scrape_run_id"], kw["source_filename"], kw["entity"],
         kw["schema_fingerprint"], kw["n_columns"], kw["sha256"], kw["byte_size"],
         kw["n_records"], kw["n_physical_lines"], kw["n_bare_cr"],
         kw["landed_uri"], _utcnow()],
    )
    return fid


def record_column_profile(con: duckdb.DuckDBPyConnection, scrape_run_id: str,
                          entity: str, rows: list[dict[str, Any]]) -> None:
    for r in rows:
        con.execute(
            "INSERT OR REPLACE INTO meta.column_profile VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [scrape_run_id, entity, r["column_name"], r["logical_type"], r["null_pct"],
             r["n_distinct"], r["min_value"], r["max_value"], r["sample_value"]],
        )


def upsert_column_availability(con: duckdb.DuckDBPyConnection, city_slug: str,
                               entity: str, scrape_id: int, rows: list[dict[str, Any]]) -> None:
    """[DQ-5] [DQ-7] Nullity is a per-city property. This table -- not a hard-coded
    drop list -- is what the mart layer consults to decide column exposure."""
    for r in rows:
        con.execute(
            "INSERT OR REPLACE INTO meta.column_availability VALUES (?, ?, ?, ?, ?, ?, ?)",
            [city_slug, entity, r["column_name"], scrape_id,
             True, r["null_pct"] >= 100.0, r["null_pct"]],
        )


def record_dq_result(con: duckdb.DuckDBPyConnection, scrape_run_id: str, *,
                     rule_id: str, entity: str, status: str, severity: str,
                     column_name: str | None = None, observed: Any = None,
                     expected: Any = None, n_failing_rows: int = 0) -> None:
    con.execute(
        "INSERT INTO meta.dq_result VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [new_id(), scrape_run_id, rule_id, entity, column_name, severity, status,
         None if observed is None else str(observed),
         None if expected is None else str(expected),
         n_failing_rows, _utcnow()],
    )


def record_duplicates(con: duckdb.DuckDBPyConnection, scrape_run_id: str,
                      findings: list[dict[str, Any]]) -> int:
    """Persist duplicate candidates. Detection only -- nothing is removed here."""
    if not findings:
        return 0
    now = _utcnow()
    con.executemany(
        "INSERT INTO meta.duplicate_candidate VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [[new_id(), scrape_run_id, f["entity"], f["method"],
          str(f["left_key"]), str(f["right_key"]),
          f.get("score"), f.get("distance_m"), f.get("evidence"), now]
         for f in findings],
    )
    return len(findings)


def record_rejects(con: duckdb.DuckDBPyConnection, scrape_run_id: str, entity: str,
                   rule_id: str, rows: list[dict[str, Any]]) -> None:
    """Rejected rows are never silently dropped -- they are stored and counted."""
    for row in rows:
        con.execute(
            "INSERT INTO meta.reject VALUES (?, ?, ?, ?, ?, ?)",
            [new_id(), scrape_run_id, entity, rule_id,
             json.dumps(row, default=str), _utcnow()],
        )


def record_lineage(con: duckdb.DuckDBPyConnection, *, scrape_run_id: str,
                   airflow_run_id: str | None, task_id: str, map_index: int | None,
                   output_dataset: str, input_datasets: list[str], transform_kind: str,
                   code_version: str, n_rows_in: int, n_rows_out: int) -> None:
    for inp in input_datasets:
        con.execute(
            "INSERT INTO meta.table_lineage VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [new_id(), scrape_run_id, airflow_run_id, task_id, map_index,
             output_dataset, inp, transform_kind, code_version,
             n_rows_in, n_rows_out, _utcnow()],
        )


# ---------------------------------------------------------------- lineage reconstruction

LINEAGE_SQL = """
WITH RECURSIVE upstream AS (
    SELECT output_dataset, input_dataset, task_id, transform_kind, code_version, 1 AS depth
    FROM   meta.table_lineage
    WHERE  output_dataset = ? AND scrape_run_id = ?
  UNION ALL
    SELECT l.output_dataset, l.input_dataset, l.task_id, l.transform_kind,
           l.code_version, u.depth + 1
    FROM   meta.table_lineage l
    JOIN   upstream u ON l.output_dataset = u.input_dataset
    WHERE  l.scrape_run_id = ? AND u.depth < 20          -- cycle guard
)
SELECT u.depth, u.input_dataset, u.output_dataset, u.task_id, u.transform_kind,
       f.source_filename, f.schema_fingerprint, f.sha256, f.landed_uri
FROM   upstream u
LEFT JOIN meta.file_ingest f
       ON f.scrape_run_id = ?
      AND u.input_dataset = 'raw.' || f.entity
ORDER BY u.depth DESC, u.input_dataset;
"""


def lineage_for(con: duckdb.DuckDBPyConnection, output_dataset: str, scrape_run_id: str):
    """Walk the lineage edge list back to the content-addressed source blob."""
    return con.execute(
        LINEAGE_SQL, [output_dataset, scrape_run_id, scrape_run_id, scrape_run_id]
    ).fetchall()
