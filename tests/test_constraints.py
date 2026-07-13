"""Regression tests for the seven data-quality constraints.

These are the tests that must never go green by accident. Each one asserts a
behaviour that exists *because of* a specific defect in the source data, and
each is named for the constraint it guards.

Run:  python -m pytest tests/ -v
"""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

import duckdb
import polars as pl
import pytest

from pipeline import ingest, meta, profiling, transform, warehouse
from pipeline.config import CityConfig, load_config
from pipeline.validate import (
    RuleResult, validate_city_identity, validate_domain_expectations, validate_scrape,
)
from pipeline.schema_registry import (
    UnknownSchemaError, classify_file, fingerprint, resolve_entity,
)

ROOT = Path(__file__).resolve().parent.parent

# Albany's local drop. Must stay in step with `source_dir` for the `albany`
# entry in config/cities.yml -- these tests read the real CSVs, not fixtures,
# because the defects they guard against only exist in the real CSVs.
SOURCE = ROOT / "data" / "albany"


# ============================================================ [DQ-1] mislabelled files

def test_router_ignores_filename_and_resolves_by_fingerprint():
    """`listings.csv` holds the DETAILED schema; `listings(detailed).csv` holds
    the SUMMARY schema. Trusting either filename loads the wrong file."""
    assert classify_file(SOURCE / "listings.csv").entity == "listings_detailed"
    assert classify_file(SOURCE / "listings(detailed).csv").entity == "listings_summary"
    assert classify_file(SOURCE / "reviews.csv").entity == "reviews_detailed"
    assert classify_file(SOURCE / "reviews(summary).csv").entity == "reviews_summary"


def test_column_count_would_have_misrouted():
    """Guards the design decision itself: a `ncols > 50` rule is not what we do.

    The detailed file has 90 columns here, but the published dictionary
    describes ~75 and older vintages differ. Marker-column presence is the
    discriminator; arity is not.
    """
    detailed = classify_file(SOURCE / "listings.csv")
    summary = classify_file(SOURCE / "listings(detailed).csv")
    assert "scrape_id" in detailed.columns
    assert "scrape_id" not in summary.columns   # the actual discriminator
    # a hypothetical 60-column vintage still routes correctly
    assert resolve_entity(("id", "scrape_id", "last_scraped", "listing_url")) == "listings_detailed"


def test_fingerprint_is_order_insensitive():
    assert fingerprint(["b", "a"]) == fingerprint(["a", "b"])


def test_unknown_schema_raises_rather_than_guessing(tmp_path):
    p = tmp_path / "mystery.csv"
    p.write_text("alpha,beta\n1,2\n", encoding="utf-8")
    with pytest.raises(UnknownSchemaError):
        classify_file(p)


def test_unapproved_fingerprint_halts_the_load(tmp_path):
    con = duckdb.connect(str(tmp_path / "m.duckdb"))
    meta.init_meta(con)
    with pytest.raises(RuntimeError, match="Unapproved schema fingerprint"):
        meta.check_or_register_fingerprint(
            con, schema_fingerprint="deadbeef1234", entity="listings_detailed",
            columns=("id",), scrape_id=1, approve_new=False)
    con.close()


# ============================================ [DQ-6] embedded newlines / null coercion

def test_csv_parser_recovers_record_counts_not_line_counts():
    """Two DIFFERENT hazards, and they must not be conflated.

    listings.csv : 679 LF bytes for 490 records -> 188 newlines embedded inside
                   quoted fields. `wc -l` / `split` / `head` corrupt it.
    reviews.csv  : 29,047 LF bytes for 29,046 records -> ZERO embedded LF, but
                   149 BARE CR bytes inside quoted comments. `wc -l` is fine
                   here; anything treating a lone CR as a terminator is not.
    """
    df = ingest.read_csv_strict(SOURCE / "listings.csv")
    assert df.height == 490
    lf, bare_cr = ingest.count_line_hazards(SOURCE / "listings.csv")
    assert (lf, lf - 1 - df.height) == (679, 188)

    rev = ingest.read_csv_strict(SOURCE / "reviews.csv")
    assert rev.height == 29_046
    lf, bare_cr = ingest.count_line_hazards(SOURCE / "reviews.csv")
    assert (lf, lf - 1 - rev.height, bare_cr) == (29_047, 0, 149)


def test_no_global_null_coercion_preserves_real_review_text():
    """pandas' default `na_values` nulls all 8 reviews a guest typed as "N/A".
    Those are real reviews with real reviewers and dates. We keep them."""
    rev = ingest.read_csv_strict(SOURCE / "reviews.csv")
    assert rev["comments"].null_count() == 0
    literal = rev.filter(pl.col("comments").is_in(["N/A", "n/a", "NA"]))
    assert literal.height == 8

    # and the sentinel policy must NOT touch them
    after = transform.normalize_sentinels(rev, "reviews_detailed")
    assert after["comments"].null_count() == 0


def test_host_verifications_literal_none_is_normalised():
    """All 490 rows hold the literal 4-char string "None" -- a scraper artifact.
    Raw keeps it verbatim; the sentinel policy nulls it; the profile calls it
    all-null so the mart excludes it."""
    df = ingest.read_csv_strict(SOURCE / "listings.csv")
    assert df["host_verifications"].null_count() == 0             # raw: verbatim
    assert set(df["host_verifications"].unique().to_list()) == {"None"}

    norm = transform.normalize_sentinels(df, "listings_detailed")
    assert norm["host_verifications"].null_count() == 490          # staged: null

    prof = profiling.profile_frame(df, sentinels=transform.SENTINELS["listings_detailed"])
    assert "host_verifications" in profiling.all_null_columns(prof)


def test_albany_has_exactly_14_all_null_columns():
    df = ingest.read_csv_strict(SOURCE / "listings.csv")
    prof = profiling.profile_frame(df, sentinels=transform.SENTINELS["listings_detailed"])
    assert len(profiling.all_null_columns(prof)) == 14


# ==================================================== [DQ-2] price parsing / sentinel

def test_parse_money_handles_thousands_separator():
    df = pl.DataFrame({"price": ["$80.43", "$1,701.00", None]})
    got = df.select(transform.parse_money("price")).to_series().to_list()
    assert got == [80.43, 1701.0, None]      # naive lstrip('$') yields None for 1,701


def test_max_nights_platform_sentinel_becomes_null():
    df = pl.DataFrame({"listing_id": ["1"], "date": ["2026-06-16"],
                       "available": ["t"], "minimum_nights": ["2"],
                       "maximum_nights": [str(transform.MAX_NIGHTS_SENTINEL)]})
    out = transform.clean_calendar(df)
    assert out["maximum_nights"][0] is None
    assert out["maximum_nights_is_sentinel"][0] is True


def test_fact_calendar_night_has_no_price_column(tmp_path):
    """[DQ-2] The source has no calendar price. Carrying one at listing x date
    grain would let `SUM(price)` fabricate revenue, so the column must not exist.

    Introspect the real catalog -- a string search over the DDL would match the
    explanatory comment rather than a column.
    """
    con = duckdb.connect(str(tmp_path / "wh.duckdb"))
    warehouse.init_warehouse(con)
    cols = [r[0] for r in con.execute(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_name = 'fact_calendar_night'").fetchall()]
    con.close()
    assert cols, "table not created"
    assert not [c for c in cols if "price" in c.lower()]
    assert "is_available" in cols


# ============================================== [DQ-4] calendar window alignment

def _cal(listing: int, start: str, n: int) -> pl.DataFrame:
    """n consecutive calendar rows for one listing, in raw (all-string) form."""
    s = dt.date.fromisoformat(start)
    return pl.DataFrame([
        {"listing_id": str(listing), "date": (s + dt.timedelta(days=i)).isoformat(),
         "available": "t", "minimum_nights": "1", "maximum_nights": "365"}
        for i in range(n)
    ])


def test_align_detects_cohorts_and_intersects_windows():
    cal = pl.concat([_cal(1, "2026-06-16", 10), _cal(2, "2026-06-22", 10)])
    out, win = transform.align_calendar_windows(transform.clean_calendar(cal),
                                                assert_dense=True)
    assert win.n_cohorts == 2
    assert (win.start, win.end) == ("2026-06-22", "2026-06-25")
    assert win.n_dates_union == 16
    assert win.n_dates_canonical == 4

    # every canonical date is covered by BOTH listings -- that is the invariant
    canon = out.filter(pl.col("is_in_canonical_window"))
    per_date = canon.group_by("date").len()["len"].unique().to_list()
    assert per_date == [2]

    # day_offset is per-listing, so it survives the cohort offset
    assert out.filter(pl.col("listing_id") == 2)["day_offset"].min() == 0


def test_non_numeric_listing_id_fails_loudly_not_silently():
    """A lenient cast would null every bad listing_id, collapsing them into one
    phantom group -- `align_calendar_windows` would then emit a structurally
    valid but silently WRONG canonical window. Keys must fail loudly."""
    bad = _cal("A", "2026-06-16", 3)   # non-numeric id
    with pytest.raises(transform.KeyCastError, match="not a valid|are not"):
        transform.clean_calendar(bad)


def test_align_raises_when_cohorts_do_not_overlap():
    cal = pl.concat([_cal(1, "2026-01-01", 5), _cal(2, "2027-01-01", 5)])
    with pytest.raises(ValueError, match="do not overlap"):
        transform.align_calendar_windows(transform.clean_calendar(cal))


def test_real_albany_calendar_yields_two_cohorts_and_359_dates():
    cal = transform.clean_calendar(ingest.read_csv_strict(SOURCE / "calendar.csv"))
    out, win = transform.align_calendar_windows(cal, assert_dense=True)
    assert win.n_cohorts == 2
    assert win.n_dates_union == 371
    assert win.n_dates_canonical == 359
    assert (win.start, win.end) == ("2026-06-22", "2027-06-15")
    assert out.filter(pl.col("is_in_canonical_window")).height == 490 * 359


# ================================================ [DQ-3] price is a booking quote

def _quote(desc: str, ppn: str = "80.43") -> str:
    return json.dumps({"quote": {
        "currency": "USD", "is_available": True, "price_per_night": ppn,
        "total_price": "2252", "taxes": None, "service_fee": None,
        "cleaning_fee": None, "discount_amount": None,
        "raw_price_line_items": [{"description": desc, "amount": "1"}],
    }})


def test_avg_monthly_quote_is_flagged_and_never_comparable():
    df = pl.DataFrame({
        "id": [1, 2],
        "price_num": [71.82, 157.0],
        "source": ["city scrape", "city scrape"],
        "price_quote_raw": [_quote("Average monthly price"), _quote("1 night x $157.00")],
    })
    out = transform.enrich_price_quote(df)
    assert out["is_avg_monthly"].to_list() == [True, False]
    assert out["is_price_comparable"].to_list() == [False, True]


def test_previous_scrape_rows_are_never_comparable():
    df = pl.DataFrame({"id": [1], "price_num": [100.0], "source": ["previous scrape"],
                       "price_quote_raw": [_quote("1 night x $100.00")]})
    out = transform.enrich_price_quote(df)
    assert out["is_previous_scrape"][0] is True
    assert out["is_price_comparable"][0] is False


def test_city_without_price_quote_column_is_not_silently_comparable():
    """[DQ-7] If a city/vintage lacks `price_quote_raw` we must not claim the
    prices are comparable -- we cannot know whether they are monthly averages."""
    df = pl.DataFrame({"id": [1], "price_num": [100.0], "source": ["city scrape"]})
    out = transform.enrich_price_quote(df)
    assert out["quote_metadata_available"][0] is False
    assert out["is_price_comparable"][0] is False   # fails closed, not open


def test_real_albany_yields_47_avg_monthly_and_404_comparable():
    df = ingest.read_csv_strict(SOURCE / "listings.csv")
    df = transform.enrich_price_quote(transform.clean_listings(df))
    assert df["is_avg_monthly"].sum() == 47
    assert df["is_price_comparable"].sum() == 404
    # and the blending distortion the split exists to prevent
    comparable = df.filter(pl.col("is_price_comparable"))["price_num"].mean()
    blended = df["price_num"].mean()
    assert blended < comparable          # avg-monthly drags the mean down


# ================================================= [DQ-5]/[DQ-7] column availability

def test_all_null_columns_are_recorded_not_dropped():
    df = ingest.read_csv_strict(SOURCE / "listings.csv")
    prof = profiling.profile_frame(df, sentinels=transform.SENTINELS["listings_detailed"])
    all_null = profiling.all_null_columns(prof)
    assert "license" in all_null and "instant_bookable" in all_null
    # the columns still exist in raw -- nullity is per-city, not a schema decision
    assert "license" in df.columns
    # ...and in the warehouse dimension
    assert "license" in warehouse.DDL


def test_bidi_isolates_are_stripped_from_host_name():
    """Airbnb wraps one Albany host's display name in U+2068/U+2069 isolates.
    They are zero-width, so the raw value looks identical to the clean one in
    every terminal -- and that host is the largest in the city (29 listings)."""
    raw = ingest.read_csv_strict(SOURCE / "listings.csv")
    affected = raw.filter(pl.col("host_name").str.contains(transform._BIDI))
    assert affected.height == 29
    assert affected["host_name"].unique().to_list() == ["⁨Premier Stay Co.⁩"]

    clean = transform.clean_listings(raw)
    assert clean.filter(pl.col("host_name").str.contains(transform._BIDI)).height == 0
    assert "Premier Stay Co." in clean["host_name"].to_list()
    # free text is NOT stripped -- there the controls are part of what was written
    assert "description" not in transform._BIDI_COLUMNS


def test_neighbourhoods_trailing_blank_row_is_dropped():
    n = ingest.read_csv_strict(SOURCE / "neighbourhoods.csv")
    assert n.height == 16                                   # trailing ",\n"
    assert transform.clean_neighbourhoods(n).height == 15


def test_geojson_null_geometry_features_are_excluded():
    gj = json.loads((SOURCE / "neighbourhoods.geojson").read_text(encoding="utf-8"))
    assert len(gj["features"]) == 17
    usable = [f for f in gj["features"] if f["geometry"] is not None]
    assert len(usable) == 15


# ==================================== city identity: data must match the declaration

# Albany is NOT in cities.yml -- the pipeline ingests Asheville only. Its CSVs
# remain in data/albany/ as the fixture these tests need, because the defects
# they guard (backwards filenames, embedded newlines, 14 all-null columns, two
# calendar cohorts, 47 average-monthly quotes) exist in those exact bytes and
# nowhere else. A downloaded city cannot reproduce DQ-1 at all: fetch.py renames
# every remote file to a schema-agnostic name on purpose.
#
# Declared here rather than read from config, so these tests do not depend on
# which cities happen to be configured.
ALBANY = CityConfig(
    slug="albany", name="Albany", region="New York", country="US",
    currency="USD", timezone="America/New_York", source_dir="data/albany",
)

# The same files, mislabelled as a euro city. This is the exact defect the guard
# was built for: cities.yml said `amsterdam` while source_dir resolved to the
# Albany CSVs, and 490 Albany listings loaded under city_slug='amsterdam' with
# currency='EUR' while every quote in them said USD.
ALBANY_AS_EUR = CityConfig(
    slug="amsterdam", name="Amsterdam", region="North Holland", country="NL",
    currency="EUR", timezone="Europe/Amsterdam", source_dir="data/albany",
)


def test_currency_declaration_catches_a_wrong_currency_city():
    """`currency` is declared in config and observed in the quote payload.
    Derived from the data it would agree with whatever it was handed."""
    listings = ingest.read_csv_strict(SOURCE / "listings.csv")

    ok = validate_city_identity(listings, ALBANY)
    assert all(r.status == "PASS" for r in ok), [r.rule_id for r in ok if r.status != "PASS"]

    bad = validate_city_identity(listings, ALBANY_AS_EUR)
    assert {r.rule_id for r in bad if r.status == "FAIL"} == {"city_currency_matches_quotes"}


def test_same_currency_cities_are_indistinguishable_which_is_the_cost_of_no_bbox():
    """A REGRESSION GUARD ON A KNOWN HOLE, not a feature.

    Albany's CSVs, labelled `asheville`, pass every identity rule: both cities
    quote USD. 490 Albany listings would load under city_slug='asheville' at
    42.6N/-73.8W and nothing in this pipeline would object.

    `city_bbox_contains_listings` was the rule that caught this. It was removed.
    If someone reinstates a coordinate check, this test SHOULD start failing --
    delete it then, and restore the guard test above it.
    """
    cfg = load_config()
    listings = ingest.read_csv_strict(SOURCE / "listings.csv")

    results = validate_city_identity(listings, cfg.city("asheville"))
    assert [r.status for r in results] == ["PASS"]
    assert not [r for r in results if r.status == "FAIL"]


def test_city_requires_exactly_one_source():
    from pipeline.config import CityConfig
    common = dict(slug="x", name="X", country="US", currency="USD", timezone="UTC")
    with pytest.raises(ValueError, match="exactly one of source_dir / source_url"):
        CityConfig(**common)
    with pytest.raises(ValueError, match="exactly one of source_dir / source_url"):
        CityConfig(**common, source_dir=".", source_url="https://x")
    with pytest.raises(ValueError, match="requires scrape_date"):
        CityConfig(**common, source_url="https://x")


# ============================== FK orphans: quarantine, don't block, don't ignore

def test_orphan_rows_are_quarantined_not_dropped_silently():
    """Inside Airbnb's Amsterdam detailed listings file is missing 96 listings
    that its calendar and reviews still reference. Blocking the city over a
    0.9% upstream quirk is wrong; loading dangling facts is also wrong."""
    parent = {1, 2}
    child = pl.DataFrame({"listing_id": [1, 1, 2, 3, 3, 3], "v": list("abcdef")})
    kept, orphans = transform.drop_orphans(child, "listing_id", parent)
    assert kept.height == 3 and orphans.height == 3
    assert set(orphans["listing_id"].to_list()) == {3}


def test_fk_rule_warns_under_budget_and_fails_over_it():
    from pipeline.validate import _fk_contained
    parent = set(range(100))
    # 1 orphan key, 1 row of 101 -> ~0.99%
    child = pl.DataFrame({"listing_id": list(range(100)) + [999]})
    under = _fk_contained(child, "listing_id", parent, "calendar", "listings.id",
                          max_orphan_pct=5.0)
    assert under.status == "WARN" and under.severity == "HARD"

    over = _fk_contained(child, "listing_id", parent, "calendar", "listings.id",
                         max_orphan_pct=0.1)
    assert over.status == "FAIL"          # a wrong-city join would be ~100%

    clean = _fk_contained(pl.DataFrame({"listing_id": [1, 2]}), "listing_id", {1, 2},
                          "calendar", "listings.id")
    assert clean.status == "PASS"


# ========================================================== idempotency / lineage

def test_fact_load_is_idempotent_per_scrape(tmp_path):
    """Re-running the same scrape must not duplicate rows. The load is
    DELETE WHERE scrape_key -> INSERT, inside one transaction."""
    con = duckdb.connect(str(tmp_path / "wh.duckdb"))
    meta.init_meta(con)
    warehouse.init_warehouse(con)

    cal = pl.DataFrame({
        "listing_id": [1, 1], "date": ["2026-06-16", "2026-06-17"],
        "is_available": [True, False], "minimum_nights": [1, 1],
        "maximum_nights": [30, 30], "cohort_id": [0, 0], "day_offset": [0, 1],
        "is_in_canonical_window": [True, True],
    }).with_columns(pl.col("date").str.to_date())

    con.execute("INSERT INTO warehouse.dim_listing VALUES "
                "(1, 1, 1, 'n', 'u', 0.0, 0.0, NULL, DATE '2026-06-16', "
                "DATE '9999-12-31', TRUE, 'h')")

    for _ in range(2):
        n = warehouse.load_fact_calendar_night(con, cal, scrape_key=1, city_key=1,
                                               scrape_date="2026-06-16")
        assert n == 2
    assert con.execute("SELECT count(*) FROM warehouse.fact_calendar_night").fetchone()[0] == 2
    con.close()


def test_lineage_walks_back_to_the_source_file():
    """`meta.file_ingest` records the misleading filename alongside the resolved
    entity, so the mislabelling can never silently flip."""
    cfg = load_config()
    if not Path(cfg.warehouse_path).exists():
        pytest.skip("no warehouse; trigger ia_ingest with {\"bootstrap\": true} first")

    con = meta.connect(cfg.warehouse_path, read_only=True)
    try:
        # Scoped to albany: with amsterdam loaded too, `meta.file_ingest` holds a
        # row per (city, entity). Amsterdam's detailed listings arrive as
        # `data__listings.csv` -- a name the router also ignores.
        row = con.execute("""
            SELECT f.source_filename, f.entity
            FROM meta.file_ingest f JOIN meta.scrape_run r USING (scrape_run_id)
            WHERE f.entity = 'listings_detailed' AND r.city_slug = 'albany'
            LIMIT 1
        """).fetchone()
        if row is None:
            pytest.skip("no completed ingest; trigger ia_ingest with {\"bootstrap\": true}")
        assert row == ("listings.csv", "listings_detailed")

        run_id = con.execute(
            "SELECT scrape_run_id FROM meta.scrape_run "
            "WHERE status = 'SUCCESS' AND city_slug = 'albany' "
            "ORDER BY started_at DESC LIMIT 1"
        ).fetchone()
        if run_id is None:
            pytest.skip("no successful scrape_run")

        edges = meta.lineage_for(con, "warehouse.fact_price_quote", run_id[0])
        datasets = {e[1] for e in edges} | {e[2] for e in edges}
        assert "raw.listings_detailed" in datasets
        assert "staged.listings_enriched" in datasets       # where is_avg_monthly is set
        assert any(e[1].startswith("landing.") for e in edges)   # reaches the source blob
    finally:
        con.close()


# ============================ domain expectations: values inside their meaning's range

def _listings(**overrides) -> pl.DataFrame:
    """One well-formed raw listing, with named columns overridden per test.

    Raw-zone semantics: every column is String, exactly as `read_csv_strict`
    leaves it. A test that hands `validate_domain_expectations` an Int64 column
    is testing a frame the pipeline never produces.
    """
    base = {
        "id": ["1"], "price": ["$120.00"],
        "latitude": ["42.65"], "longitude": ["-73.75"],
        "minimum_nights": ["2"], "maximum_nights": ["365"],
        "availability_365": ["180"], "number_of_reviews": ["12"],
        "review_scores_rating": ["4.8"], "last_scraped": ["2026-06-16"],
    }
    base.update({k: [v] for k, v in overrides.items()})
    # Force String even for an all-null override: a Null-dtype column has no
    # `.str` namespace, and `parse_money` would raise on a frame the real raw
    # zone never produces.
    return pl.DataFrame(base, schema={k: pl.String for k in base})


def _reviews(date: str = "2026-06-01") -> pl.DataFrame:
    return pl.DataFrame({"id": ["9"], "listing_id": ["1"], "date": [date]},
                        schema={"id": pl.String, "listing_id": pl.String, "date": pl.String})


def _calendar(date: str = "2026-06-16") -> pl.DataFrame:
    return pl.DataFrame({"listing_id": ["1"], "date": [date], "available": ["t"]},
                        schema={"listing_id": pl.String, "date": pl.String,
                                "available": pl.String})


def _rules(listings, calendar=None, reviews=None) -> dict[str, RuleResult]:
    results = validate_domain_expectations(
        listings, calendar if calendar is not None else _calendar(),
        reviews if reviews is not None else _reviews())
    return {r.rule_id: r for r in results}


def test_clean_listing_passes_every_domain_rule():
    """The guard against a rule that fires on good data: nothing here may WARN."""
    rules = _rules(_listings())
    offenders = {rid: r.observed for rid, r in rules.items() if r.status != "PASS"}
    assert offenders == {}


def test_negative_price_fails_hard():
    """The spec's own example. Note this cannot reach us through `price_format`,
    whose regex rejects a leading minus -- the rule guards the parsed number so
    it still holds if that regex is ever relaxed."""
    r = _rules(_listings(price="-$50.00"))["price_non_negative"]
    assert (r.severity, r.status) == ("HARD", "FAIL")
    assert r.n_failing_rows == 1


def test_zero_price_warns_but_does_not_block():
    """A $0.00 quote is what an unbookable listing renders as. Real, but never a
    nightly rate -- averaging it in drags the mean down silently."""
    r = _rules(_listings(price="$0.00"))["price_nonzero"]
    assert (r.severity, r.status) == ("SOFT", "WARN")


def test_null_price_is_unknown_not_negative():
    """5 Albany listings have a null price. Calling those negative would be a
    lie, and imputing here would destroy the signal profile_raw needs."""
    rules = _rules(_listings(price=None))
    assert rules["price_non_negative"].status == "PASS"
    assert rules["price_nonzero"].status == "PASS"


def test_latitude_past_the_pole_fails_hard():
    r = _rules(_listings(latitude="91.0"))["latitude_valid"]
    assert (r.severity, r.status) == ("HARD", "FAIL")


def test_longitude_past_the_antimeridian_fails_hard():
    r = _rules(_listings(longitude="-181.0"))["longitude_valid"]
    assert (r.severity, r.status) == ("HARD", "FAIL")


def test_null_island_warns_although_both_axes_are_in_range():
    """(0, 0) passes latitude_valid and longitude_valid on its own. It is the
    signature of a geocoder that failed and returned zeros."""
    rules = _rules(_listings(latitude="0.0", longitude="0.0"))
    assert rules["latitude_valid"].status == "PASS"
    assert rules["longitude_valid"].status == "PASS"
    assert rules["coordinates_not_null_island"].status == "WARN"


def test_availability_accepts_366_for_a_leap_vintage():
    """0..366, not 0..365 -- which is why calendar_days_per_listing is SOFT."""
    assert _rules(_listings(availability_365="366"))["availability_365_range"].status == "PASS"
    assert _rules(_listings(availability_365="367"))["availability_365_range"].status == "FAIL"


def test_maximum_nights_below_minimum_warns():
    rules = _rules(_listings(minimum_nights="30", maximum_nights="7"))
    assert rules["maximum_nights_gte_minimum"].status == "WARN"


def test_review_dated_after_the_scrape_that_found_it_warns():
    """Compared as ISO-8601 strings, which sort chronologically -- no date
    parsing, so no locale can break it."""
    rules = _rules(_listings(last_scraped="2026-06-16"), reviews=_reviews("2026-07-01"))
    assert rules["review_date_not_after_scrape"].status == "WARN"
    assert rules["review_date_not_after_scrape"].n_failing_rows == 1


def test_absent_optional_column_is_skipped_not_failed():
    """[DQ-7] `review_scores_rating` is absent or all-null in some cities. A rule
    that fired every time would train everyone to ignore it."""
    listings = _listings().drop("review_scores_rating")
    assert "review_scores_rating_range" not in _rules(listings)


def test_domain_rules_run_inside_validate_scrape():
    """Wiring test: the rules must reach `meta.dq_result`, not just exist."""
    rep = validate_scrape(_listings(price="-$50.00"), _calendar(), _reviews(),
                          pl.DataFrame({"neighbourhood": ["x"]}))
    assert "price_non_negative" in {r.rule_id for r in rep.results}
    assert not rep.ok
