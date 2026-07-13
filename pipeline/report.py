"""Data-quality report: one document per scrape, summarising every ingested file.

Reads `meta` and nothing else. That is deliberate on two counts.

It means the report can be produced for a scrape that FAILED -- a quarantined
run has no warehouse rows and no staged Parquet, but it does have
`meta.file_ingest`, `meta.column_profile`, `meta.duplicate_candidate` and
`meta.dq_result`. The run you most want a report for is the one that broke.

And it means the report is a *view* of the audit trail rather than a second
source of truth. Nothing here recomputes a null rate or re-reads a CSV. If the
report and the warehouse ever disagree, the report is wrong by construction and
the tables are right, which is the only sane direction for that error to run.

Rendered to Markdown for a human and JSON for a machine. The Markdown is also
logged by the `emit_dq_report` task, so it is readable in the Airflow UI without
leaving the browser.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb

# How many rows of each "worst offenders" table to show. The full data is in
# meta; this is a summary, and a 90-row completeness table nobody scrolls
# through is the same as no table at all.
TOP_N = 15


def _rows(con: duckdb.DuckDBPyConnection, sql: str, params: list[Any]) -> list[dict]:
    cur = con.execute(sql, params)
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, r)) for r in cur.fetchall()]


# ------------------------------------------------------------------- gathering

def build(con: duckdb.DuckDBPyConnection, scrape_run_id: str) -> dict[str, Any]:
    """Collect every fact this report shows. Pure reads."""
    run = _rows(con, "SELECT * FROM meta.scrape_run WHERE scrape_run_id = ?",
                [scrape_run_id])
    if not run:
        raise KeyError(f"no meta.scrape_run row for {scrape_run_id!r}")

    files = _rows(con, """
        SELECT source_filename, entity, schema_fingerprint, n_columns, n_records,
               byte_size, n_physical_lines - n_records AS embedded_newlines,
               n_bare_cr, sha256
        FROM meta.file_ingest WHERE scrape_run_id = ?
        ORDER BY entity
    """, [scrape_run_id])

    # Data-type distribution: how many columns of each inferred type, per entity.
    types = _rows(con, """
        SELECT entity, logical_type, count(*) AS n_columns
        FROM meta.column_profile WHERE scrape_run_id = ?
        GROUP BY 1, 2 ORDER BY entity, n_columns DESC
    """, [scrape_run_id])

    # Completeness: which fields are most frequently missing.
    completeness = _rows(con, f"""
        SELECT entity, column_name, null_pct, n_distinct, logical_type
        FROM meta.column_profile
        WHERE scrape_run_id = ? AND null_pct > 0
        ORDER BY null_pct DESC, entity, column_name
        LIMIT {TOP_N}
    """, [scrape_run_id])

    all_null = _rows(con, """
        SELECT entity, column_name FROM meta.column_profile
        WHERE scrape_run_id = ? AND null_pct >= 100.0
        ORDER BY entity, column_name
    """, [scrape_run_id])

    # Cardinality: a column with one distinct value carries no information; a
    # column with n_distinct = n_records is a candidate key.
    cardinality = _rows(con, """
        SELECT entity, column_name, n_distinct, logical_type
        FROM meta.column_profile
        WHERE scrape_run_id = ? AND null_pct < 100.0 AND n_distinct <= 1
        ORDER BY entity, column_name
    """, [scrape_run_id])

    dupes_by_method = _rows(con, """
        SELECT entity, method, count(*) AS n_pairs
        FROM meta.duplicate_candidate WHERE scrape_run_id = ?
        GROUP BY 1, 2 ORDER BY n_pairs DESC
    """, [scrape_run_id])

    fuzzy = _rows(con, f"""
        SELECT left_key, right_key, method, score, distance_m, evidence
        FROM meta.duplicate_candidate
        WHERE scrape_run_id = ? AND method LIKE 'fuzzy%'
        ORDER BY score DESC, distance_m ASC
        LIMIT {TOP_N}
    """, [scrape_run_id])

    dq = _rows(con, """
        SELECT rule_id, entity, column_name, severity, status,
               observed_value, expected_value, n_failing_rows
        FROM meta.dq_result WHERE scrape_run_id = ?
        ORDER BY CASE status WHEN 'FAIL' THEN 0 WHEN 'WARN' THEN 1 ELSE 2 END,
                 severity, rule_id
    """, [scrape_run_id])

    rejects = _rows(con, """
        SELECT entity, rule_id, count(*) AS n_rows
        FROM meta.reject WHERE scrape_run_id = ?
        GROUP BY 1, 2 ORDER BY n_rows DESC
    """, [scrape_run_id])

    return {
        "generated_at": datetime.now(timezone.utc).replace(tzinfo=None).isoformat(timespec="seconds"),
        "run": run[0],
        "files": files,
        "type_distribution": types,
        "completeness": completeness,
        "all_null_columns": all_null,
        "zero_cardinality": cardinality,
        "duplicates_by_method": dupes_by_method,
        "fuzzy_candidates": fuzzy,
        "dq_results": dq,
        "rejects": rejects,
    }


# ------------------------------------------------------------------- rendering

def _table(headers: list[str], rows: list[list[Any]]) -> list[str]:
    if not rows:
        return ["_none_", ""]
    out = ["| " + " | ".join(headers) + " |",
           "|" + "|".join("---" for _ in headers) + "|"]
    out += ["| " + " | ".join("" if c is None else str(c) for c in r) + " |" for r in rows]
    out.append("")
    return out


def render_markdown(d: dict[str, Any]) -> str:
    run = d["run"]
    L: list[str] = [
        f"# Data quality report — {run['city_slug']} / scrape {run['scrape_id']}",
        "",
        f"- status: **{run['status']}**",
        f"- scrape_run_id: `{run['scrape_run_id']}`",
        f"- airflow_run_id: `{run['airflow_run_id']}`",
        f"- code_version: `{run['code_version']}`",
        f"- generated: {d['generated_at']}Z",
        "",
    ]

    fails = [r for r in d["dq_results"] if r["status"] == "FAIL"]
    warns = [r for r in d["dq_results"] if r["status"] == "WARN"]
    passes = len(d["dq_results"]) - len(fails) - len(warns)
    L += [f"**{passes} passed, {len(warns)} warned, {len(fails)} failed**", ""]

    L += ["## Files ingested", "",
          "`source_filename` is recorded and never trusted: the entity comes from "
          "the column fingerprint. Where the two disagree, the filename is wrong.",
          ""]
    L += _table(
        ["file", "entity (by fingerprint)", "fp", "cols", "records",
         "bytes", "embedded LF", "bare CR"],
        [[f["source_filename"], f["entity"], f["schema_fingerprint"], f["n_columns"],
          f"{f['n_records']:,}", f"{f['byte_size']:,}",
          f["embedded_newlines"], f["n_bare_cr"]] for f in d["files"]])

    L += ["## Data-type distribution", ""]
    L += _table(["entity", "inferred type", "columns"],
                [[t["entity"], t["logical_type"], t["n_columns"]]
                 for t in d["type_distribution"]])

    L += ["## Completeness — most frequently missing fields", "",
          "Nullity is per-city, so a column empty here may be populated elsewhere. "
          "All-null columns are recorded and excluded at the mart boundary, never "
          "dropped from the warehouse.",
          ""]
    L += _table(["entity", "column", "null %", "distinct", "type"],
                [[c["entity"], c["column_name"], f"{c['null_pct']:.2f}",
                  f"{c['n_distinct']:,}", c["logical_type"]] for c in d["completeness"]])

    if d["all_null_columns"]:
        by_entity: dict[str, list[str]] = {}
        for r in d["all_null_columns"]:
            by_entity.setdefault(r["entity"], []).append(r["column_name"])
        L += [f"**{len(d['all_null_columns'])} columns are 100% null:**", ""]
        L += [f"- `{e}`: {', '.join(cs)}" for e, cs in sorted(by_entity.items())]
        L += [""]

    if d["zero_cardinality"]:
        L += ["## Constant columns (cardinality 1)", "",
              "Present, populated, and carrying no information.", ""]
        L += _table(["entity", "column", "distinct", "type"],
                    [[c["entity"], c["column_name"], c["n_distinct"], c["logical_type"]]
                     for c in d["zero_cardinality"]])

    L += ["## Duplicate records", "",
          "Detected, not removed. `exact_key` collisions are collapsed downstream "
          "by `transform.dedupe`; the fuzzy pairs below are **candidates** and "
          "nothing acts on them. Two flats in one building share a name and sit "
          "twelve metres apart, and both are real.",
          ""]
    L += _table(["entity", "method", "pairs"],
                [[x["entity"], x["method"], f"{x['n_pairs']:,}"]
                 for x in d["duplicates_by_method"]])

    if d["fuzzy_candidates"]:
        L += ["### Top fuzzy candidates", ""]
        L += _table(["left", "right", "method", "score", "metres", "evidence"],
                    [[f["left_key"], f["right_key"], f["method"], f["score"],
                      f["distance_m"], f["evidence"]] for f in d["fuzzy_candidates"]])

    L += ["## Data-quality rules", ""]
    L += _table(["rule", "entity", "severity", "status", "observed", "expected", "rows"],
                [[r["rule_id"], r["entity"], r["severity"], r["status"],
                  r["observed_value"], r["expected_value"], f"{r['n_failing_rows']:,}"]
                 for r in d["dq_results"]])

    L += ["## Quarantined rows", "",
          "Rows sent to `meta.reject` rather than loaded. Never silently dropped.",
          ""]
    L += _table(["entity", "rule", "rows"],
                [[r["entity"], r["rule_id"], f"{r['n_rows']:,}"] for r in d["rejects"]])

    return "\n".join(L) + "\n"


# ---------------------------------------------------------------------- writing

def write(d: dict[str, Any], reports_dir: Path) -> tuple[Path, Path]:
    """Write `<reports_dir>/city=<slug>/scrape_id=<id>.{md,json}`."""
    run = d["run"]
    out = reports_dir / f"city={run['city_slug']}"
    out.mkdir(parents=True, exist_ok=True)

    md = out / f"scrape_id={run['scrape_id']}.md"
    js = out / f"scrape_id={run['scrape_id']}.json"
    md.write_text(render_markdown(d), encoding="utf-8")
    js.write_text(json.dumps(d, indent=2, default=str), encoding="utf-8")
    return md, js
