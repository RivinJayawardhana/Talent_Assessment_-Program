"""Reconstruct data lineage for one output table, source to sink.

    python -m tools.lineage warehouse.fact_price_quote
    python -m tools.lineage mart.nightly_price --city asheville

Reads `meta.table_lineage`, which the pipeline appends to on every task that
produces a dataset. Nothing here talks to Airflow: `airflow_run_id` is stored
as a join key so a warehouse anomaly can be traced back to an Airflow log line,
but the audit trail must outlive Airflow's metadata DB, which gets purged.

Opens the warehouse READ-ONLY. DuckDB is single-writer, and attaching
read-write while the scheduler holds the file would either block the run or be
blocked by it.
"""

from __future__ import annotations

import argparse
import sys

from pipeline import meta
from pipeline.config import load_config


def _hr(title: str) -> None:
    print(f"\n{'=' * 78}\n{title}\n{'=' * 78}")


def show_lineage(output_dataset: str, city: str | None = None) -> int:
    cfg = load_config()
    if not cfg.warehouse_path.exists():
        print(f"no warehouse at {cfg.warehouse_path} -- trigger the DAG first")
        return 1

    con = meta.connect(cfg.warehouse_path, read_only=True)
    try:
        sql = ("SELECT scrape_run_id FROM meta.scrape_run WHERE status = 'SUCCESS' "
               + ("AND city_slug = ? " if city else "")
               + "ORDER BY started_at DESC LIMIT 1")
        row = con.execute(sql, [city] if city else []).fetchone()
        if not row:
            where = f" for city {city!r}" if city else ""
            print(f"no successful scrape_run{where} yet")
            return 1

        run_id = row[0]
        rows = meta.lineage_for(con, output_dataset, run_id)
        if not rows:
            print(f"{output_dataset!r} has no lineage in scrape_run_id={run_id}. "
                  f"Check the dataset name against meta.table_lineage.output_dataset.")
            return 1

        _hr(f"lineage: {output_dataset}   (scrape_run_id={run_id})")
        for depth, inp, out, task, kind, fname, fp, sha, uri in rows:
            src = f"   <- file {fname!r} fp={fp} sha={sha[:12]}…" if sha else ""
            print(f"  depth {depth}: {inp}\n            -> {out}  [{task}, {kind}]{src}")
        return 0
    finally:
        con.close()


def main() -> int:
    ap = argparse.ArgumentParser(prog="python -m tools.lineage")
    ap.add_argument("dataset", help="output table, e.g. warehouse.fact_price_quote")
    ap.add_argument("--city", metavar="SLUG",
                    help="trace the latest successful run for this city only")
    a = ap.parse_args()
    return show_lineage(a.dataset, a.city)


if __name__ == "__main__":
    sys.exit(main())
