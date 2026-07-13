"""Data-quality contract gate.

HARD rules fail the scrape and trigger rollback. SOFT rules emit WARN and are
surfaced in the run report and Slack, but do not stop the load.

The split matters. `calendar rows == n_listings * 365` held exactly for Albany,
but a different city or vintage may publish 366 nights, so it is SOFT. PK
uniqueness and FK containment are structural invariants -- those are HARD.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any

import polars as pl

from .transform import parse_money


@dataclass
class RuleResult:
    rule_id: str
    entity: str
    severity: str            # HARD | SOFT
    status: str              # PASS | FAIL | WARN
    observed: Any = None
    expected: Any = None
    n_failing_rows: int = 0
    column_name: str | None = None
    rejects: list[dict] = field(default_factory=list)


@dataclass
class ValidationReport:
    results: list[RuleResult] = field(default_factory=list)

    def add(self, r: RuleResult) -> None:
        self.results.append(r)

    @property
    def hard_failures(self) -> list[RuleResult]:
        return [r for r in self.results if r.severity == "HARD" and r.status == "FAIL"]

    @property
    def warnings(self) -> list[RuleResult]:
        return [r for r in self.results if r.status == "WARN"]

    @property
    def ok(self) -> bool:
        return not self.hard_failures

    def summary(self) -> str:
        p = sum(r.status == "PASS" for r in self.results)
        w = len(self.warnings)
        f = len(self.hard_failures)
        return f"{p} passed, {w} warned, {f} hard-failed"


def _pk_unique(df: pl.DataFrame, entity: str, keys: list[str]) -> RuleResult:
    present = [k for k in keys if k in df.columns]
    if len(present) != len(keys):
        return RuleResult(f"pk_unique[{'+'.join(keys)}]", entity, "HARD", "FAIL",
                          observed=f"missing columns {set(keys) - set(present)}")
    dupes = df.height - df.select(keys).unique().height
    return RuleResult(f"pk_unique[{'+'.join(keys)}]", entity, "HARD",
                      "PASS" if dupes == 0 else "FAIL",
                      observed=dupes, expected=0, n_failing_rows=dupes)


def _not_null(df: pl.DataFrame, entity: str, col: str) -> RuleResult:
    n = df[col].null_count() if col in df.columns else df.height
    return RuleResult(f"not_null[{col}]", entity, "HARD",
                      "PASS" if n == 0 else "FAIL",
                      observed=n, expected=0, n_failing_rows=n, column_name=col)


def _fk_contained(child: pl.DataFrame, child_col: str, parent_keys: set[str],
                  entity: str, parent: str, *, max_orphan_pct: float = 5.0) -> RuleResult:
    """Referential integrity, with a tolerance.

    A blanket HARD failure here was wrong. Inside Airbnb's Amsterdam export
    genuinely ships a detailed `listings.csv.gz` with 10,369 rows while its
    `visualisations/listings.csv` has 10,465 -- the detailed file is missing 96
    listings that the calendar and reviews both reference. That is 0.9% of
    calendar rows and 1.7% of review rows, and it is an upstream quirk, not a
    corrupt download (two independent CSV parsers agree).

    So: orphans are QUARANTINED to meta.reject and their rows dropped before
    load, which keeps the star schema clean. The rule still FAILS hard if the
    orphan share exceeds `max_orphan_pct` -- a wrong-city join would be ~100%.

    Statuses: PASS (no orphans) | WARN (tolerated, quarantined) | FAIL (over budget).
    """
    orphans = set(child[child_col].drop_nulls().to_list()) - parent_keys
    if not orphans:
        return RuleResult(f"fk[{entity}.{child_col} -> {parent}]", entity, "HARD",
                          "PASS", observed=0, expected=0, column_name=child_col)

    orphan_rows = child.filter(pl.col(child_col).is_in(list(orphans))).height
    pct = 100.0 * orphan_rows / max(child.height, 1)
    status = "WARN" if pct <= max_orphan_pct else "FAIL"

    return RuleResult(
        f"fk[{entity}.{child_col} -> {parent}]", entity, "HARD", status,
        observed=f"{len(orphans)} orphan keys, {orphan_rows:,} rows ({pct:.2f}%)",
        expected=f"<= {max_orphan_pct}% of rows",
        n_failing_rows=orphan_rows, column_name=child_col,
        rejects=[{child_col: o} for o in sorted(orphans)[:100]])


_NEG_INF, _POS_INF = float("-inf"), float("inf")


def _range_rule(df: pl.DataFrame, entity: str, col: str, *, rule_id: str,
                lo: float = _NEG_INF, hi: float = _POS_INF, severity: str = "HARD",
                value: pl.Expr | None = None) -> RuleResult | None:
    """Bound a numeric column, ignoring nulls.

    A null is `unknown`, not `out of range`. `price` is null for 5 Albany
    listings whose booking quote failed to render; calling those negative would
    be a lie, and imputing them here would destroy the signal that
    `profile_raw` needs. Nullity is [DQ-5]'s problem, not this rule's.

    Returns None -- not a FAIL -- when the column is absent. [DQ-7] Columns
    differ across cities, and `meta.column_availability` already records
    presence. A rule that fired on every city missing an optional column would
    train everyone to ignore it.
    """
    if col not in df.columns:
        return None

    v = value if value is not None else pl.col(col).cast(pl.Float64, strict=False)
    ident = pl.col("id") if "id" in df.columns else pl.lit(None, dtype=pl.String)
    frame = df.select(ident.alias("id"), v.alias(col))
    bad = frame.filter(pl.col(col).is_not_null() & ~pl.col(col).is_between(lo, hi))

    fail_status = "FAIL" if severity == "HARD" else "WARN"
    sample = bad.head(1).to_dicts()
    return RuleResult(
        rule_id, entity, severity, "PASS" if bad.height == 0 else fail_status,
        observed=(f"{bad.height} rows outside [{lo}, {hi}]"
                  + (f", e.g. {sample[0]}" if sample else "")),
        expected=f"{lo} <= {col} <= {hi}",
        n_failing_rows=bad.height, column_name=col,
        rejects=bad.head(50).to_dicts())


def _predicate_rule(df: pl.DataFrame, entity: str, *, rule_id: str, bad: pl.Expr,
                    expected: str, severity: str, column_name: str | None = None,
                    cols: list[str] | None = None) -> RuleResult:
    """Generic 'no row may satisfy `bad`' rule, for checks a range cannot express."""
    offending = df.filter(bad)
    keep = [c for c in (cols or []) if c in df.columns]
    if "id" in df.columns:
        keep = ["id"] + keep
    fail_status = "FAIL" if severity == "HARD" else "WARN"
    return RuleResult(
        rule_id, entity, severity, "PASS" if offending.height == 0 else fail_status,
        observed=offending.height, expected=expected,
        n_failing_rows=offending.height, column_name=column_name,
        rejects=offending.select(keep).head(50).to_dicts() if keep else [])


def validate_domain_expectations(listings: pl.DataFrame, calendar: pl.DataFrame,
                                 reviews: pl.DataFrame) -> list[RuleResult]:
    """Does each value fall inside the range its meaning allows?

    Distinct from `validate_city_identity`, which asks whether the data belongs
    to *this* city. These rules would hold for any city on earth: a price below
    zero, a latitude past the pole, and a negative review count are wrong
    everywhere.

    Severity is calibrated against what the source is known to publish. HARD is
    reserved for values that cannot exist under any reading of the data, and
    where a violation therefore means the file is corrupt or misrouted. Anything
    Inside Airbnb might plausibly emit -- a one-night minimum recorded as zero,
    a rating outside 0..5 after a schema change -- is SOFT, so it surfaces in
    the report without rolling back a load that is otherwise sound.

    Every rule here runs on the RAW zone, where every column is String. The
    casts are `strict=False` on purpose: an unparseable price becomes null and
    is skipped, because `price_format` already owns that failure and two rules
    reporting one defect makes the report harder to read, not safer.
    """
    out: list[RuleResult] = []

    def add(r: RuleResult | None) -> None:
        if r is not None:
            out.append(r)

    # ---- money -------------------------------------------------------------
    # `parse_money` strips the `$` and the thousands separator. The `$` is a
    # formatting artifact of the export and appears on EUR listings too; the
    # real currency lives in `price_quote_raw` and is checked by city identity.
    if "price" in listings.columns:
        price = parse_money("price")

        # HARD, and it can never fire on a well-formed file -- `price_format`
        # rejects a leading minus before we get here. That redundancy is the
        # point: this rule holds on the parsed number, so it still guards the
        # day someone relaxes the regex or feeds staged data through.
        add(_range_rule(listings, "listings_detailed", "price",
                        rule_id="price_non_negative", lo=0.0, value=price))

        # SOFT. A $0.00 quote is not impossible -- it is what an unbookable
        # listing sometimes renders as -- but it is never a real nightly rate,
        # and averaging it in drags the mean down silently.
        add(_predicate_rule(
            listings, "listings_detailed", rule_id="price_nonzero",
            bad=price.is_not_null() & (price == 0.0),
            expected="price > 0 where present", severity="SOFT",
            column_name="price", cols=["price"]))

    # ---- geography ---------------------------------------------------------
    # Global validity, not city extent. Since `bbox` was removed these are the
    # ONLY coordinate checks in the pipeline: they catch a latitude past the pole
    # but not a listing in the wrong country, because 42.6N/-73.8W is a perfectly
    # valid coordinate -- it is just Albany, not Asheville.
    lat = pl.col("latitude").cast(pl.Float64, strict=False)
    lon = pl.col("longitude").cast(pl.Float64, strict=False)

    add(_range_rule(listings, "listings_detailed", "latitude",
                    rule_id="latitude_valid", lo=-90.0, hi=90.0))
    add(_range_rule(listings, "listings_detailed", "longitude",
                    rule_id="longitude_valid", lo=-180.0, hi=180.0))

    # Null Island. (0, 0) is inside the valid range for both axes and is the
    # canonical signature of a geocoder that failed and returned zeros.
    #
    # Left SOFT, but note this is now UNENFORCED: the bbox rule used to be what
    # actually blocked such a listing, and it is gone. A scrape containing
    # coordinates at (0, 0) will warn and load. Promote to HARD once a few
    # scrapes confirm the source never emits them.
    if {"latitude", "longitude"} <= set(listings.columns):
        add(_predicate_rule(
            listings, "listings_detailed", rule_id="coordinates_not_null_island",
            bad=(lat == 0.0) & (lon == 0.0),
            expected="no listing at exactly (0, 0)", severity="SOFT",
            cols=["latitude", "longitude"]))

    # ---- booking constraints ----------------------------------------------
    # SOFT: a zero-night minimum is nonsense, but it is upstream's nonsense and
    # has never been observed in these drops. Promote to HARD once a few scrapes
    # confirm it stays clean -- failing a load on an unobserved rule is how you
    # teach people to pass --bootstrap without reading.
    add(_range_rule(listings, "listings_detailed", "minimum_nights",
                    rule_id="minimum_nights_positive", lo=1.0, severity="SOFT"))

    if {"minimum_nights", "maximum_nights"} <= set(listings.columns):
        mn = pl.col("minimum_nights").cast(pl.Int64, strict=False)
        mx = pl.col("maximum_nights").cast(pl.Int64, strict=False)
        add(_predicate_rule(
            listings, "listings_detailed", rule_id="maximum_nights_gte_minimum",
            bad=mn.is_not_null() & mx.is_not_null() & (mx < mn),
            expected="maximum_nights >= minimum_nights", severity="SOFT",
            cols=["minimum_nights", "maximum_nights"]))

    # 0..366, not 0..365. A leap-year vintage publishes 366 nights, and the
    # calendar-density rule is SOFT for exactly that reason.
    add(_range_rule(listings, "listings_detailed", "availability_365",
                    rule_id="availability_365_range", lo=0.0, hi=366.0))

    # ---- reviews -----------------------------------------------------------
    add(_range_rule(listings, "listings_detailed", "number_of_reviews",
                    rule_id="number_of_reviews_non_negative", lo=0.0))

    add(_range_rule(listings, "listings_detailed", "review_scores_rating",
                    rule_id="review_scores_rating_range", lo=0.0, hi=5.0,
                    severity="SOFT"))

    # A review cannot predate its own listing's scrape. Compared as strings on
    # purpose: both columns are ISO-8601 in the raw zone, and ISO-8601 sorts
    # lexicographically, so this needs no date parsing and cannot be broken by
    # a locale.
    if "date" in reviews.columns and "last_scraped" in listings.columns:
        scraped_on = listings["last_scraped"].drop_nulls().max()
        if scraped_on:
            add(_predicate_rule(
                reviews, "reviews_detailed", rule_id="review_date_not_after_scrape",
                bad=pl.col("date").is_not_null() & (pl.col("date") > pl.lit(scraped_on)),
                expected=f"review date <= {scraped_on}", severity="SOFT",
                column_name="date", cols=["listing_id", "date"]))

    # ---- calendar ----------------------------------------------------------
    # [DQ-2] There is deliberately no price rule here: the calendar has no price
    # column. See warehouse.DDL -- `fact_calendar_night` has none either.
    if "date" in calendar.columns:
        add(_predicate_rule(
            calendar, "calendar", rule_id="calendar_date_parseable",
            bad=pl.col("date").is_not_null()
                & ~pl.col("date").str.contains(r"^\d{4}-\d{2}-\d{2}$"),
            expected="every calendar date is ISO-8601", severity="HARD",
            column_name="date", cols=["listing_id", "date"]))

    return out


def validate_city_identity(listings: pl.DataFrame, city) -> list[RuleResult]:
    """Does the DATA belong to the city the CONFIG says it is?

    This exists because it did not, once. `cities.yml` was pointed at Amsterdam
    while `source_dir` still resolved to the Albany CSVs, and 490 Albany
    listings loaded under `city_slug='amsterdam'` with `currency='EUR'` --
    while every price quote in them said USD and every coordinate sat at
    42.6N, -73.8W. Nothing objected.

    `currency` is what remains of that guard. It is a DECLARATION, checked
    against the quote payload: derived from the data it would agree with
    whatever it was handed and could never contradict it.

    KNOWN LIMITATION, and it is a large one. Currency cannot distinguish two
    cities that share one. Point `asheville` at Albany's CSVs and every rule
    here passes -- both quote USD -- and 490 Albany listings load under
    city_slug='asheville'. The coordinate check that caught exactly this was
    removed deliberately; see git history for `city_bbox_contains_listings`.
    A mislabelled same-currency city now loads silently, and nothing in this
    pipeline will tell you.
    """
    out: list[RuleResult] = []

    if "price_quote_raw" in listings.columns:
        found = set()
        for raw in listings["price_quote_raw"].drop_nulls().head(500).to_list():
            try:
                cur = json.loads(raw)["quote"].get("currency")
            except (json.JSONDecodeError, KeyError, TypeError):
                continue
            if cur:
                found.add(cur)
        mismatched = found - {city.currency}
        out.append(RuleResult(
            "city_currency_matches_quotes", "listings_detailed", "HARD",
            "PASS" if not mismatched else "FAIL",
            observed=sorted(found) or "no currency in quotes",
            expected=city.currency, n_failing_rows=len(mismatched),
            column_name="price_quote_raw"))

    return out


def validate_scrape(
    listings: pl.DataFrame,
    calendar: pl.DataFrame,
    reviews: pl.DataFrame,
    neighbourhoods: pl.DataFrame,
    *,
    expected_calendar_days: int = 365,
    city=None,
    listings_summary: pl.DataFrame | None = None,
    max_orphan_pct: float = 5.0,
) -> ValidationReport:
    rep = ValidationReport()

    # ---- city identity (HARD) ---------------------------------------------
    # Currency only. The geographic checks are gone, so this cannot catch a city
    # pointed at another same-currency city's files.
    if city is not None:
        for r in validate_city_identity(listings, city):
            rep.add(r)

    # ---- the two listings files must agree on their population (SOFT) ------
    # Albany: identical, 490 == 490. Amsterdam: the DETAILED file is missing 96
    # listings the SUMMARY file has. Worth knowing; not worth blocking.
    if listings_summary is not None:
        d_ids, s_ids = set(listings["id"].to_list()), set(listings_summary["id"].to_list())
        only_summary, only_detailed = s_ids - d_ids, d_ids - s_ids
        rep.add(RuleResult(
            "listings_detailed_matches_summary", "listings_detailed", "SOFT",
            "PASS" if not (only_summary or only_detailed) else "WARN",
            observed=f"{len(only_summary)} only in summary, {len(only_detailed)} only in detailed",
            expected="identical id sets",
            n_failing_rows=len(only_summary) + len(only_detailed)))

    # ---- structural invariants (HARD) --------------------------------------
    rep.add(_pk_unique(listings, "listings_detailed", ["id"]))
    rep.add(_not_null(listings, "listings_detailed", "id"))
    rep.add(_pk_unique(calendar, "calendar", ["listing_id", "date"]))
    rep.add(_pk_unique(reviews, "reviews_detailed", ["id"]))

    listing_ids = set(listings["id"].to_list())
    rep.add(_fk_contained(calendar, "listing_id", listing_ids, "calendar", "listings.id",
                          max_orphan_pct=max_orphan_pct))
    rep.add(_fk_contained(reviews, "listing_id", listing_ids, "reviews_detailed", "listings.id",
                          max_orphan_pct=max_orphan_pct))

    # ---- domain expectations (mixed HARD/SOFT) -----------------------------
    # Value-level sanity that holds for every city: no negative price, no
    # latitude past the pole, no review dated after the scrape that found it.
    for r in validate_domain_expectations(listings, calendar, reviews):
        rep.add(r)

    # ---- price format (HARD): the $ and thousands separator must be parseable
    if "price" in listings.columns:
        bad = listings.filter(
            pl.col("price").is_not_null()
            & ~pl.col("price").str.contains(r"^\$[\d,]+\.\d{2}$")
        )
        rep.add(RuleResult("price_format", "listings_detailed", "HARD",
                           "PASS" if bad.height == 0 else "FAIL",
                           observed=bad.height, expected=0,
                           n_failing_rows=bad.height, column_name="price",
                           rejects=bad.select("id", "price").head(50).to_dicts()))

    # ---- calendar density (SOFT): 365 held exactly for Albany, may not elsewhere
    per_listing = calendar.group_by("listing_id").len()
    off = per_listing.filter(pl.col("len") != expected_calendar_days)
    rep.add(RuleResult("calendar_days_per_listing", "calendar", "SOFT",
                       "PASS" if off.height == 0 else "WARN",
                       observed=f"{off.height} listings != {expected_calendar_days}",
                       expected=expected_calendar_days, n_failing_rows=off.height))

    # ---- listings with no calendar at all (HARD): every listing must have one
    missing_cal = listing_ids - set(calendar["listing_id"].to_list())
    rep.add(RuleResult("every_listing_has_calendar", "calendar", "HARD",
                       "PASS" if not missing_cal else "FAIL",
                       observed=len(missing_cal), expected=0,
                       n_failing_rows=len(missing_cal)))

    # ---- neighbourhood vocabulary agreement (HARD) -------------------------
    # [DQ-7] `neighbourhood` in the DETAILED file is 100% null; the ward lives in
    # `neighbourhood_cleansed`. Joining on the wrong one is the classic trap.
    if "neighbourhood_cleansed" in listings.columns:
        wards = set(neighbourhoods["neighbourhood"].drop_nulls().to_list())
        used = set(listings["neighbourhood_cleansed"].drop_nulls().to_list())
        orphan_wards = used - wards
        rep.add(RuleResult("ward_vocabulary", "listings_detailed", "HARD",
                           "PASS" if not orphan_wards else "FAIL",
                           observed=sorted(orphan_wards)[:5], expected="subset of neighbourhoods.csv",
                           n_failing_rows=len(orphan_wards),
                           column_name="neighbourhood_cleansed"))

    # ---- cross-file reconciliation (SOFT): derived columns must agree -------
    if "availability_365" in listings.columns:
        cal_avail = (calendar.filter(pl.col("available") == "t")
                     .group_by("listing_id").len().rename({"len": "cal_avail"}))
        chk = (listings.select(pl.col("id"), pl.col("availability_365").cast(pl.Int64))
               .join(cal_avail, left_on="id", right_on="listing_id", how="left")
               .with_columns(pl.col("cal_avail").fill_null(0)))
        mism = chk.filter(pl.col("availability_365") != pl.col("cal_avail"))
        rep.add(RuleResult("availability_365_reconciles_to_calendar", "listings_detailed",
                           "SOFT", "PASS" if mism.height == 0 else "WARN",
                           observed=mism.height, expected=0, n_failing_rows=mism.height))

    if "number_of_reviews" in listings.columns:
        nrev = reviews.group_by("listing_id").len().rename({"len": "actual"})
        chk = (listings.select(pl.col("id"), pl.col("number_of_reviews").cast(pl.Int64))
               .join(nrev, left_on="id", right_on="listing_id", how="left")
               .with_columns(pl.col("actual").fill_null(0)))
        mism = chk.filter(pl.col("number_of_reviews") != pl.col("actual"))
        rep.add(RuleResult("number_of_reviews_reconciles", "listings_detailed",
                           "SOFT", "PASS" if mism.height == 0 else "WARN",
                           observed=mism.height, expected=0, n_failing_rows=mism.height))

    return rep
