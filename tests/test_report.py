"""The data-quality report.

Two properties matter more than the formatting. The report must be producible
for a scrape that FAILED -- that is the run whose report you actually need --
and it must never recompute a number that `meta` already holds.
"""

from __future__ import annotations

import json
from datetime import datetime

import duckdb
import pytest

from pipeline import meta, report


@pytest.fixture()
def con(tmp_path):
    c = duckdb.connect(str(tmp_path / "wh.duckdb"))
    meta.init_meta(c)
    yield c
    c.close()


def _start(con, *, status="RUNNING") -> str:
    run_id = meta.start_scrape_run(
        con, city_slug="albany", scrape_id=20260616211424,
        airflow_dag_id="ia_ingest", airflow_run_id="manual__x",
        map_index=0, code_version="test")
    con.execute("UPDATE meta.scrape_run SET status = ? WHERE scrape_run_id = ?",
                [status, run_id])
    return run_id


def test_report_builds_for_a_quarantined_scrape_that_never_reached_the_warehouse(con):
    """A HARD failure raises before any warehouse write. The report reads meta,
    which validate_raw_contract populates BEFORE it raises."""
    run_id = _start(con, status="QUARANTINED")
    meta.record_dq_result(
        con, run_id, rule_id="city_currency_matches_quotes", entity="listings_detailed",
        status="FAIL", severity="HARD",
        observed="['USD']", expected="EUR", n_failing_rows=1)

    d = report.build(con, run_id)
    assert d["run"]["status"] == "QUARANTINED"
    assert d["dq_results"][0]["rule_id"] == "city_currency_matches_quotes"

    md = report.render_markdown(d)
    assert "0 passed, 0 warned, 1 failed" in md
    assert "city_currency_matches_quotes" in md


def test_failures_sort_above_warnings_above_passes(con):
    run_id = _start(con)
    for rule, status, sev in [("a_pass", "PASS", "HARD"),
                              ("b_warn", "WARN", "SOFT"),
                              ("c_fail", "FAIL", "HARD")]:
        meta.record_dq_result(con, run_id, rule_id=rule, entity="e",
                              status=status, severity=sev)
    d = report.build(con, run_id)
    assert [r["rule_id"] for r in d["dq_results"]] == ["c_fail", "b_warn", "a_pass"]


def test_report_of_a_run_with_no_findings_still_renders(con):
    """An empty section must say so, not raise on an empty table."""
    run_id = _start(con, status="SUCCESS")
    md = report.render_markdown(report.build(con, run_id))
    assert "# Data quality report — albany" in md
    assert "_none_" in md               # the empty-table placeholder


def test_unknown_scrape_run_raises_rather_than_rendering_an_empty_report(con):
    with pytest.raises(KeyError, match="no meta.scrape_run row"):
        report.build(con, "does-not-exist")


def test_duplicates_are_summarised_by_method(con):
    run_id = _start(con)
    meta.record_duplicates(con, run_id, [
        {"entity": "listings_detailed", "method": "exact_key",
         "left_key": "1", "right_key": "1", "score": 100.0,
         "distance_m": None, "evidence": "2 rows share id=1"},
        {"entity": "listings_detailed", "method": "fuzzy_strict",
         "left_key": "7", "right_key": "9", "score": 91.0,
         "distance_m": 12.4, "evidence": "'Cozy Loft' ~ 'Loft Cozy'"},
    ])
    d = report.build(con, run_id)
    assert {x["method"]: x["n_pairs"] for x in d["duplicates_by_method"]} == {
        "exact_key": 1, "fuzzy_strict": 1}
    # only fuzzy pairs are listed individually -- exact_key needs no adjudication
    assert [f["left_key"] for f in d["fuzzy_candidates"]] == ["7"]

    md = report.render_markdown(d)
    assert "Detected, not removed" in md
    assert "Cozy Loft" in md


def test_completeness_and_type_distribution_come_from_column_profile(con):
    run_id = _start(con)
    meta.record_column_profile(con, run_id, "listings_detailed", [
        {"column_name": "license", "logical_type": "string", "null_pct": 100.0,
         "n_distinct": 0, "min_value": None, "max_value": None, "sample_value": None},
        {"column_name": "price", "logical_type": "currency", "null_pct": 1.02,
         "n_distinct": 312, "min_value": "$10.00", "max_value": "$999.00",
         "sample_value": "$120.00"},
        {"column_name": "scrape_id", "logical_type": "integer", "null_pct": 0.0,
         "n_distinct": 1, "min_value": "1", "max_value": "1", "sample_value": "1"},
    ])
    d = report.build(con, run_id)

    assert {t["logical_type"]: t["n_columns"] for t in d["type_distribution"]} == {
        "string": 1, "currency": 1, "integer": 1}

    # sorted by null_pct descending: the most-missing field first
    assert [c["column_name"] for c in d["completeness"]] == ["license", "price"]
    assert [c["column_name"] for c in d["all_null_columns"]] == ["license"]
    # populated, but one distinct value -> carries no information
    assert [c["column_name"] for c in d["zero_cardinality"]] == ["scrape_id"]


def test_write_emits_markdown_and_json_side_by_side(con, tmp_path):
    run_id = _start(con, status="SUCCESS")
    d = report.build(con, run_id)
    md, js = report.write(d, tmp_path / "reports")

    assert md.parent.name == "city=albany"
    assert md.name == "scrape_id=20260616211424.md"
    assert md.read_text(encoding="utf-8").startswith("# Data quality report")

    # the JSON must round-trip: it is the machine-readable half
    loaded = json.loads(js.read_text(encoding="utf-8"))
    assert loaded["run"]["scrape_run_id"] == run_id


def test_json_serialises_timestamps_rather_than_crashing(con):
    """meta.scrape_run.started_at is a datetime; json.dumps needs default=str."""
    run_id = _start(con)
    d = report.build(con, run_id)
    assert isinstance(d["run"]["started_at"], datetime)
    json.dumps(d, default=str)      # must not raise
