"""Task layer.

One function per Airflow task. Each is a pure function of its inputs plus the
zone it reads from -- never of an XCom-passed DataFrame. Tasks communicate
through the lake (raw/staged Parquet) and through `meta`, so any task can be
re-run in isolation and the DAG file stays a thin orchestration shell.

`ctx` is the small, JSON-serialisable dict that DOES travel through XCom:
    {city_slug, scrape_id, source_dir, scrape_run_id, airflow_run_id, map_index}
"""

from __future__ import annotations

import json
import logging
import os
import subprocess
from pathlib import Path
from typing import Any

import polars as pl

from . import dupes, ingest, meta, profiling, report, transform, warehouse
from .config import PipelineConfig, load_config
from .validate import validate_scrape

log = logging.getLogger(__name__)

CANONICAL = ("listings_detailed", "calendar", "reviews_detailed", "neighbourhoods")
REDUNDANT = ("listings_summary", "reviews_summary")


def code_version() -> str:
    """git sha of the DAG repo, stamped onto every lineage edge."""
    try:
        return subprocess.check_output(
            ["git", "rev-parse", "--short", "HEAD"], stderr=subprocess.DEVNULL, text=True
        ).strip()
    except Exception:
        return os.environ.get("PIPELINE_CODE_VERSION", "unversioned")


# ==================================================================== discovery

def discover_available_scrapes(cfg: PipelineConfig | None = None,
                               city_slugs: list[str] | None = None) -> list[dict]:
    """Enumerate every available scrape, optionally narrowed to named cities.

    `city_slugs=None` means every city in cities.yml -- the scheduled behaviour.
    Passing slugs is what lets a manual run process one city on demand without
    touching config or code.

    An unknown slug raises KeyError from `cfg.city()` rather than quietly
    discovering nothing. A run that silently processes zero cities because of a
    typo looks identical to a run where nothing was new, and the short-circuit
    would paint it green.
    """
    cfg = cfg or load_config()
    cities = [cfg.city(s) for s in city_slugs] if city_slugs else None
    return [d.as_dict() | {"n_files": len(d.files)}
            for d in ingest.discover_scrapes(cfg, cities)]


def filter_new_scrapes(discovered: list[dict], cfg: PipelineConfig | None = None) -> list[dict]:
    """The primary incremental gate: anti-join against meta.scrape_run."""
    cfg = cfg or load_config()
    con = meta.connect(cfg.warehouse_path)
    meta.init_meta(con)
    try:
        return [d for d in discovered
                if not meta.is_scrape_loaded(con, d["city_slug"], d["scrape_id"])]
    finally:
        con.close()


def short_circuit_if_nothing_new(new_scrapes: list[dict]) -> bool:
    """ShortCircuitOperator body. Nothing to do is a SUCCESS, not a failure."""
    if not new_scrapes:
        log.info("No new scrape_ids. Skipping ~40 downstream tasks.")
        return False
    log.info("New scrapes: %s", [(d["city_slug"], d["scrape_id"]) for d in new_scrapes])
    return True


# ================================================================ ingest -> raw

def start_run(ctx: dict, cfg: PipelineConfig | None = None) -> dict:
    cfg = cfg or load_config()
    con = meta.connect(cfg.warehouse_path)
    meta.init_meta(con)
    try:
        run_id = meta.start_scrape_run(
            con, city_slug=ctx["city_slug"], scrape_id=ctx["scrape_id"],
            airflow_dag_id=ctx.get("dag_id"), airflow_run_id=ctx.get("airflow_run_id"),
            map_index=ctx.get("map_index"), code_version=code_version(),
        )
    finally:
        con.close()
    return ctx | {"scrape_run_id": run_id}


def land_and_raw(ctx: dict, cfg: PipelineConfig | None = None) -> dict:
    """Land (content-addressed) + write raw Parquet + register fingerprints.

    [DQ-1] Entity comes from the fingerprint router. The filename is stored in
    meta.file_ingest.source_filename and used for nothing else.
    """
    cfg = cfg or load_config()
    city = cfg.city(ctx["city_slug"])
    files = ingest.classify_dir(cfg.resolve_source_dir(city))

    con = meta.connect(cfg.warehouse_path)
    meta.init_meta(con)
    manifest: dict[str, Any] = {}
    try:
        for entity, fs in files.items():
            meta.check_or_register_fingerprint(
                con, schema_fingerprint=fs.schema_fingerprint, entity=entity,
                columns=fs.columns, scrape_id=ctx["scrape_id"],
                approve_new=cfg.approve_new_fingerprints,
            )
            landed_uri, sha, size = ingest.land_file(cfg, ctx["city_slug"], ctx["scrape_id"], fs)
            raw_path, n_records, n_lines, n_bare_cr = ingest.land_to_raw(
                cfg, ctx["city_slug"], ctx["scrape_id"], fs,
                airflow_run_id=ctx.get("airflow_run_id"))

            meta.record_file_ingest(
                con, scrape_run_id=ctx["scrape_run_id"],
                source_filename=fs.source_filename, entity=entity,
                schema_fingerprint=fs.schema_fingerprint, n_columns=fs.n_columns,
                sha256=sha, byte_size=size, n_records=n_records,
                n_physical_lines=n_lines, n_bare_cr=n_bare_cr,
                landed_uri=str(landed_uri))

            meta.record_lineage(
                con, scrape_run_id=ctx["scrape_run_id"],
                airflow_run_id=ctx.get("airflow_run_id"), task_id="land_and_raw",
                map_index=ctx.get("map_index"), output_dataset=f"raw.{entity}",
                input_datasets=[f"landing.{sha[:12]}"], transform_kind="ingest",
                code_version=code_version(), n_rows_in=n_records, n_rows_out=n_records)

            manifest[entity] = {
                "source_filename": fs.source_filename,
                "schema_fingerprint": fs.schema_fingerprint,
                "n_columns": fs.n_columns, "n_records": n_records,
                "n_physical_lines": n_lines, "sha256": sha,
                # [DQ-6] two distinct hazards, tracked separately
                "embedded_newlines": n_lines - 1 - n_records,
                "bare_cr": n_bare_cr,
            }
    finally:
        con.close()
    return ctx | {"manifest": manifest}


# ======================================================================= profile

def profile_raw(ctx: dict, cfg: PipelineConfig | None = None) -> dict:
    cfg = cfg or load_config()
    con = meta.connect(cfg.warehouse_path)
    meta.init_meta(con)
    all_null: dict[str, list[str]] = {}
    try:
        for entity in CANONICAL:
            df = ingest.read_raw(cfg, ctx["city_slug"], ctx["scrape_id"], entity)
            prof = profiling.profile_frame(df, sentinels=transform.SENTINELS.get(entity, {}))
            meta.record_column_profile(con, ctx["scrape_run_id"], entity, prof)
            meta.upsert_column_availability(con, ctx["city_slug"], entity,
                                            ctx["scrape_id"], prof)
            all_null[entity] = profiling.all_null_columns(prof)
    finally:
        con.close()
    log.info("all-null columns: %s", {k: len(v) for k, v in all_null.items()})
    return ctx | {"all_null_columns": all_null}


# ==================================================================== duplicates

def detect_duplicates(ctx: dict, cfg: PipelineConfig | None = None) -> dict:
    """Detect and DOCUMENT duplicates. Nothing is dropped here.

    Runs on the RAW zone, before `transform.dedupe` collapses exact key
    collisions on the way to staged. Running it after would find nothing and
    report a clean scrape, which is precisely the blind spot this closes.
    """
    cfg = cfg or load_config()
    cs, sid = ctx["city_slug"], ctx["scrape_id"]

    findings = dupes.detect_all(
        listings=ingest.read_raw(cfg, cs, sid, "listings_detailed"),
        calendar=ingest.read_raw(cfg, cs, sid, "calendar"),
        reviews=ingest.read_raw(cfg, cs, sid, "reviews_detailed"),
    )

    con = meta.connect(cfg.warehouse_path)
    meta.init_meta(con)
    try:
        meta.record_duplicates(con, ctx["scrape_run_id"], findings)
    finally:
        con.close()

    summary = dupes.summarise(findings)
    log.info("duplicate candidates: %s", summary or "none")
    return ctx | {"duplicate_summary": summary}


def emit_dq_report(ctx: dict, cfg: PipelineConfig | None = None) -> dict:
    """Render the data-quality report for this scrape, pass or fail.

    Reads `meta` only, so it works for a quarantined run that never reached the
    warehouse -- which is the run whose report you actually need. The caller
    wires this with trigger_rule=ALL_DONE for exactly that reason.
    """
    cfg = cfg or load_config()
    con = meta.connect(cfg.warehouse_path, read_only=True)
    try:
        data = report.build(con, ctx["scrape_run_id"])
    finally:
        con.close()

    md_path, json_path = report.write(data, cfg.reports_dir)
    # Logged in full so the report is readable in the Airflow UI without a shell.
    log.info("data-quality report\n%s", report.render_markdown(data))
    log.info("report written: %s", md_path)
    return ctx | {"report_md": str(md_path), "report_json": str(json_path)}


# ====================================================================== validate

def validate_raw_contract(ctx: dict, cfg: PipelineConfig | None = None) -> dict:
    cfg = cfg or load_config()
    city = cfg.city(ctx["city_slug"])
    r = lambda e: ingest.read_raw(cfg, ctx["city_slug"], ctx["scrape_id"], e)  # noqa: E731

    # The geojson is no longer read here. It was the input to
    # `city_bbox_contains_geometry`, which is gone. `load_geometries` still reads
    # it for dim_neighbourhood -- that is a different purpose and still needed.

    # `rep`, not `report` -- the module `pipeline.report` is imported above, and
    # shadowing it here would break the next person who reaches for it.
    rep = validate_scrape(
        r("listings_detailed"), r("calendar"), r("reviews_detailed"), r("neighbourhoods"),
        expected_calendar_days=city.expected_calendar_days,
        city=city,                             # currency check only
        listings_summary=r("listings_summary"),
        max_orphan_pct=cfg.fk_orphan_max_pct,
    )

    # Persist BEFORE raising. A quarantined scrape must leave its evidence behind,
    # or `emit_dq_report` has nothing to report and the failure is only a log line.
    con = meta.connect(cfg.warehouse_path)
    meta.init_meta(con)
    try:
        for res in rep.results:
            meta.record_dq_result(
                con, ctx["scrape_run_id"], rule_id=res.rule_id, entity=res.entity,
                status=res.status, severity=res.severity, column_name=res.column_name,
                observed=res.observed, expected=res.expected,
                n_failing_rows=res.n_failing_rows)
            if res.rejects:
                meta.record_rejects(con, ctx["scrape_run_id"], res.entity,
                                    res.rule_id, res.rejects)
    finally:
        con.close()

    if not rep.ok:
        raise ValueError(
            "HARD data-quality failures, scrape quarantined: "
            + "; ".join(f"{f.rule_id}={f.observed}" for f in rep.hard_failures))
    return ctx | {"dq_summary": rep.summary(),
                  "dq_warnings": [w.rule_id for w in rep.warnings]}


# ============================================================ dedupe/clean/align

def build_staged(ctx: dict, cfg: PipelineConfig | None = None) -> dict:
    """dedupe -> clean -> align -> enrich, writing one staged Parquet per entity."""
    cfg = cfg or load_config()
    city = cfg.city(ctx["city_slug"])
    cs, sid = ctx["city_slug"], ctx["scrape_id"]
    con = meta.connect(cfg.warehouse_path)
    meta.init_meta(con)

    def lin(task, out, ins, kind, nin, nout):
        meta.record_lineage(con, scrape_run_id=ctx["scrape_run_id"],
                            airflow_run_id=ctx.get("airflow_run_id"), task_id=task,
                            map_index=ctx.get("map_index"), output_dataset=out,
                            input_datasets=ins, transform_kind=kind,
                            code_version=code_version(), n_rows_in=nin, n_rows_out=nout)

    try:
        # ---- listings -------------------------------------------------------
        raw_l = ingest.read_raw(cfg, cs, sid, "listings_detailed")
        d = transform.dedupe(transform.normalize_sentinels(raw_l, "listings_detailed"), ["id"])
        lin("dedupe_listings", "staged.listings_deduped", ["raw.listings_detailed"],
            "dedupe", raw_l.height, d.height)

        c = transform.clean_listings(d)
        lin("clean_types", "staged.listings_clean", ["staged.listings_deduped"],
            "clean", d.height, c.height)

        e = transform.enrich_price_quote(c)                       # [DQ-3]
        lin("enrich_price_quote", "staged.listings_enriched", ["staged.listings_clean"],
            "enrich", c.height, e.height)

        e = transform.enrich_derived(e, expected_calendar_days=city.expected_calendar_days)
        ingest.write_staged(cfg, cs, sid, "listings", e)

        amen = transform.explode_amenities(e)
        ingest.write_staged(cfg, cs, sid, "listing_amenities", amen)
        lin("enrich_derived", "staged.listing_amenities", ["staged.listings_enriched"],
            "enrich", e.height, amen.height)

        listing_ids = set(e["id"].to_list())
        quarantined: dict[str, int] = {}

        def quarantine(child, entity: str):
            """Drop rows whose listing_id has no parent, recording every one.

            MUST run before align_calendar_windows: an orphan listing's window
            would otherwise take part in the canonical-window intersection and
            silently shrink it.
            """
            kept, orphans = transform.drop_orphans(child, "listing_id", listing_ids)
            if orphans.height:
                quarantined[entity] = orphans.height
                meta.record_rejects(
                    con, ctx["scrape_run_id"], entity, "fk_orphan_listing_id",
                    orphans.head(200).to_dicts())
                meta.record_dq_result(
                    con, ctx["scrape_run_id"], rule_id="quarantined_orphan_rows",
                    entity=entity, severity="HARD", status="WARN",
                    observed=orphans.height, expected=0,
                    n_failing_rows=orphans.height, column_name="listing_id")
            return kept

        # ---- calendar -------------------------------------------------------
        raw_c = ingest.read_raw(cfg, cs, sid, "calendar")
        cal = transform.dedupe(raw_c, ["listing_id", "date"])
        cal = transform.clean_calendar(cal)
        cal = quarantine(cal, "calendar")
        cal, window = transform.align_calendar_windows(                # [DQ-4]
            cal, assert_dense=cfg.assert_dense_canonical_window)
        ingest.write_staged(cfg, cs, sid, "calendar", cal)
        lin("align_calendar_windows", "staged.calendar", ["raw.calendar"],
            "align", raw_c.height, cal.height)

        # ---- reviews --------------------------------------------------------
        raw_r = ingest.read_raw(cfg, cs, sid, "reviews_detailed")
        rev = transform.clean_reviews(transform.dedupe(raw_r, ["id"]))
        rev = quarantine(rev, "reviews_detailed")
        ingest.write_staged(cfg, cs, sid, "reviews", rev)
        lin("clean_types", "staged.reviews", ["raw.reviews_detailed"],
            "clean", raw_r.height, rev.height)

        # ---- neighbourhoods -------------------------------------------------
        raw_n = ingest.read_raw(cfg, cs, sid, "neighbourhoods")
        neigh = transform.clean_neighbourhoods(raw_n)
        ingest.write_staged(cfg, cs, sid, "neighbourhoods", neigh)
        lin("clean_types", "staged.neighbourhoods", ["raw.neighbourhoods"],
            "clean", raw_n.height, neigh.height)
    finally:
        con.close()

    return ctx | {
        "canonical_window": [window.start, window.end],
        "n_cohorts": window.n_cohorts,
        "n_dates_union": window.n_dates_union,
        "n_dates_canonical": window.n_dates_canonical,
        "quarantined_orphan_rows": quarantined,
        "counts": {"n_listings": e.height, "n_reviews": rev.height,
                   "n_calendar_nights": cal.height},
    }


# ========================================================================= load

def _read_staged(cfg, cs, sid, name) -> pl.DataFrame:
    return pl.read_parquet(cfg.staged_dir / f"city={cs}" / f"scrape_id={sid}" / f"{name}.parquet")


def load_geometries(cfg, city) -> dict[str, str]:
    """Drop the 2 null-geometry GeoJSON features rather than let a spatial join throw."""
    path = cfg.resolve_source_dir(city) / "neighbourhoods.geojson"
    if not path.exists():
        return {}
    gj = json.loads(path.read_text(encoding="utf-8"))
    return {
        f["properties"]["neighbourhood"]: json.dumps(f["geometry"])
        for f in gj.get("features", [])
        if f.get("geometry") is not None and f.get("properties", {}).get("neighbourhood")
    }


def load_dimensions(ctx: dict, cfg: PipelineConfig | None = None) -> dict:
    cfg = cfg or load_config()
    city = cfg.city(ctx["city_slug"])
    cs, sid = ctx["city_slug"], ctx["scrape_id"]
    listings = _read_staged(cfg, cs, sid, "listings")
    neigh = _read_staged(cfg, cs, sid, "neighbourhoods")
    scrape_date = str(listings["last_scraped"].min())

    con = meta.connect(cfg.warehouse_path)
    meta.init_meta(con)
    warehouse.init_warehouse(con)
    try:
        with meta.transaction(con):
            city_key = warehouse.upsert_city(con, city)
            warehouse.upsert_neighbourhoods(con, city_key, neigh, load_geometries(cfg, city))
            warehouse.upsert_lookups(con, listings)

            class _W:  # dim_scrape needs the persisted canonical window
                start, end = ctx["canonical_window"]
                n_cohorts = ctx["n_cohorts"]

            scrape_key = warehouse.upsert_scrape(
                con, city_key=city_key, scrape_id=sid, scrape_date=scrape_date,
                n_listings=listings.height, window=_W,
                source_sha256=ctx["manifest"]["listings_detailed"]["sha256"])

            l_closed, l_new = warehouse.upsert_dim_listing(con, listings, city_key, scrape_date)
            h_closed, h_new = warehouse.upsert_dim_host(con, listings, city_key, scrape_date)

        meta.record_lineage(con, scrape_run_id=ctx["scrape_run_id"],
                            airflow_run_id=ctx.get("airflow_run_id"), task_id="load_dimensions",
                            map_index=ctx.get("map_index"),
                            output_dataset="warehouse.dim_listing",
                            input_datasets=["staged.listings"], transform_kind="dim_upsert",
                            code_version=code_version(), n_rows_in=listings.height, n_rows_out=l_new)
    finally:
        con.close()

    return ctx | {"city_key": city_key, "scrape_key": scrape_key, "scrape_date": scrape_date,
                  "scd2": {"listing_closed": l_closed, "listing_new": l_new,
                           "host_closed": h_closed, "host_new": h_new}}


def load_facts(ctx: dict, cfg: PipelineConfig | None = None) -> dict:
    """DuckDB is single-writer -- in Airflow this task carries
    `max_active_tis_per_dag=1`. Facts are loaded inside one transaction so a
    mid-load crash leaves the warehouse untouched."""
    cfg = cfg or load_config()
    cs, sid = ctx["city_slug"], ctx["scrape_id"]
    sk, ck, sd = ctx["scrape_key"], ctx["city_key"], ctx["scrape_date"]

    listings = _read_staged(cfg, cs, sid, "listings")
    cal = _read_staged(cfg, cs, sid, "calendar")
    rev = _read_staged(cfg, cs, sid, "reviews")
    amen = _read_staged(cfg, cs, sid, "listing_amenities")

    con = meta.connect(cfg.warehouse_path)
    meta.init_meta(con)
    warehouse.init_warehouse(con)
    try:
        with meta.transaction(con):
            n_snap = warehouse.load_fact_listing_snapshot(con, listings, scrape_key=sk,
                                                          city_key=ck, scrape_date=sd)
            n_pq = warehouse.load_fact_price_quote(con, listings, scrape_key=sk,
                                                   city_key=ck, scrape_date=sd)
            n_cal = warehouse.load_fact_calendar_night(con, cal, scrape_key=sk,
                                                       city_key=ck, scrape_date=sd)
            n_rev = warehouse.load_fact_review(con, rev, scrape_key=sk, city_key=ck, scrape_date=sd)
            n_am = warehouse.load_bridge_amenities(con, amen, city_key=ck, scrape_date=sd)

        for out, src, n in (("warehouse.fact_listing_snapshot", "staged.listings", n_snap),
                            ("warehouse.fact_price_quote", "staged.listings_enriched", n_pq),
                            ("warehouse.fact_calendar_night", "staged.calendar", n_cal),
                            ("warehouse.fact_review", "staged.reviews", n_rev)):
            meta.record_lineage(con, scrape_run_id=ctx["scrape_run_id"],
                                airflow_run_id=ctx.get("airflow_run_id"), task_id="load_facts",
                                map_index=ctx.get("map_index"), output_dataset=out,
                                input_datasets=[src], transform_kind="fact_load",
                                code_version=code_version(), n_rows_in=listings.height, n_rows_out=n)
    finally:
        con.close()

    return ctx | {"loaded": {"snapshot": n_snap, "price_quote": n_pq, "calendar": n_cal,
                             "reviews_new": n_rev, "amenity_edges": n_am}}


# =================================================================== post-load

def post_load_dq(ctx: dict, cfg: PipelineConfig | None = None) -> dict:
    """Validates only the new scrape_key. Referential integrity + reconciliation."""
    cfg = cfg or load_config()
    sk = ctx["scrape_key"]
    con = meta.connect(cfg.warehouse_path)
    checks: list[tuple[str, str, int, int]] = []   # (name, severity, observed, expected)
    try:
        q = lambda s: con.execute(s, [sk]).fetchone()[0]  # noqa: E731

        # ---- HARD: invariants THIS PIPELINE guarantees. A breach is our bug.
        checks.append(("fact_snapshot_orphan_listing_key", "HARD", q("""
            SELECT count(*) FROM warehouse.fact_listing_snapshot f
            LEFT JOIN warehouse.dim_listing d USING (listing_key)
            WHERE f.scrape_key = ? AND d.listing_key IS NULL"""), 0))

        checks.append(("fact_calendar_orphan_date_key", "HARD", q("""
            SELECT count(*) FROM warehouse.fact_calendar_night f
            LEFT JOIN warehouse.dim_date d USING (date_key)
            WHERE f.scrape_key = ? AND d.date_key IS NULL"""), 0))

        # [DQ-4] the canonical window must be dense in the warehouse too:
        # every date in it is covered by exactly n_listings rows.
        checks.append(("canonical_window_dense", "HARD", con.execute("""
            WITH n AS (SELECT count(DISTINCT listing_key) AS k
                       FROM warehouse.fact_calendar_night WHERE scrape_key = ?),
                 per_date AS (SELECT date_key, count(*) AS c
                              FROM warehouse.fact_calendar_night
                              WHERE scrape_key = ? AND is_in_canonical_window
                              GROUP BY date_key)
            SELECT count(*) FROM per_date, n WHERE per_date.c <> n.k
        """, [sk, sk]).fetchone()[0], 0))

        # [DQ-3] no average-monthly listing may leak into the comparable set
        checks.append(("no_avg_monthly_in_comparable", "HARD", q("""
            SELECT count(*) FROM warehouse.fact_price_quote
            WHERE scrape_key = ? AND is_price_comparable AND is_avg_monthly"""), 0))

        # ---- SOFT: invariants UPSTREAM claims. A breach is Inside Airbnb's.
        #
        # `availability_365` should equal the count of available nights in the
        # calendar. It does for all 490 Albany listings and for 10,366 of
        # Amsterdam's 10,369 -- three disagree. That is an inconsistency between
        # two columns the source publishes, not something the pipeline can fix,
        # and it must not roll back an otherwise clean 3.8M-row load.
        #
        # The same rule is SOFT in validate.py. Two severities for one rule was
        # a bug: the raw gate warned, then the post-load gate failed on it.
        checks.append(("availability_365_reconciles", "SOFT", q("""
            SELECT count(*) FROM (
              SELECT f.listing_key, f.availability_365,
                     sum(CASE WHEN c.is_available THEN 1 ELSE 0 END) AS cal_avail
              FROM warehouse.fact_listing_snapshot f
              JOIN warehouse.fact_calendar_night c
                ON c.scrape_key = f.scrape_key AND c.listing_key = f.listing_key
              WHERE f.scrape_key = ? GROUP BY 1, 2)
            WHERE availability_365 <> cal_avail"""), 0))

        failures = [(n, got, want) for n, sev, got, want in checks
                    if sev == "HARD" and got != want]
        warnings = [(n, got, want) for n, sev, got, want in checks
                    if sev == "SOFT" and got != want]

        for name, sev, got, want in checks:
            status = "PASS" if got == want else ("FAIL" if sev == "HARD" else "WARN")
            meta.record_dq_result(con, ctx["scrape_run_id"], rule_id=name,
                                  entity="warehouse", severity=sev, status=status,
                                  observed=got, expected=want, n_failing_rows=got)
    finally:
        con.close()

    return ctx | {"post_load_checks": checks, "post_load_ok": not failures,
                  "post_load_failures": failures, "post_load_warnings": warnings}


def branch_on_dq_result(ctx: dict, prefix: str = "") -> str:
    """Branch body -- both paths do real work, which is why this is a branch and
    not a short-circuit. A short-circuit would silently skip publication and
    leave a half-loaded warehouse.

    `prefix` must be the TaskGroup id (e.g. "per_scrape.") because Airflow
    resolves branch return values against fully-qualified task_ids.
    """
    return f"{prefix}refresh_marts" if ctx.get("post_load_ok") else f"{prefix}rollback"


def rollback_scrape(ctx: dict, cfg: PipelineConfig | None = None) -> None:
    cfg = cfg or load_config()
    con = meta.connect(cfg.warehouse_path)
    try:
        with meta.transaction(con):
            warehouse.rollback_scrape(con, ctx["scrape_key"])
        meta.finish_scrape_run(con, ctx["scrape_run_id"], status="FAILED")
    finally:
        con.close()
    raise RuntimeError(f"post_load_dq failed: {ctx.get('post_load_failures')}")


def refresh_marts(ctx: dict, cfg: PipelineConfig | None = None) -> dict:
    cfg = cfg or load_config()
    con = meta.connect(cfg.warehouse_path)
    try:
        warehouse.build_marts(con)
        view, excluded = warehouse.build_city_listing_mart(con, ctx["city_slug"])
    finally:
        con.close()
    return ctx | {"city_mart": view, "columns_excluded_all_null": excluded}


def mark_scrape_success(ctx: dict, cfg: PipelineConfig | None = None) -> dict:
    cfg = cfg or load_config()
    con = meta.connect(cfg.warehouse_path)
    try:
        meta.finish_scrape_run(con, ctx["scrape_run_id"], status="SUCCESS",
                               canonical_window=tuple(ctx["canonical_window"]),
                               counts=ctx["counts"])
    finally:
        con.close()
    return ctx
