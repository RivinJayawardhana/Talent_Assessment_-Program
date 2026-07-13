"""Dedupe -> clean -> align -> enrich.

Every function here is pure: DataFrame in, DataFrame out. No I/O, no Airflow.
That is what makes the constraint logic testable without an orchestrator.

Constraint ownership:
  * clean_listings          -- price string parsing, 1125 sentinel        [DQ-2]
  * align_calendar_windows  -- cohort detection + canonical window        [DQ-4]
  * enrich_price_quote      -- is_avg_monthly / is_price_comparable       [DQ-3]
  * every function          -- guards on column presence                  [DQ-7]
"""

from __future__ import annotations

import json
import math
import re
from dataclasses import dataclass

import polars as pl

# Airbnb's platform default for "no maximum set" (~3 years). 63,746 of Albany's
# calendar-nights carry it. Treating it as a real host choice produces a bimodal
# artifact at 1125 that contaminates every maximum_nights aggregate.
MAX_NIGHTS_SENTINEL = 1125

OCCUPANCY_CAP_RATE = 0.70   # Inside Airbnb "San Francisco Model" documented cap

_DISCOUNT_PRIORITY = (
    ("Monthly stay discount", "monthly"),
    ("Airbnb monthly stay savings", "airbnb_monthly_savings"),
    ("Weekly stay discount", "weekly"),
    ("Early booking discount", "early_booking"),
    ("Special offer", "special"),
)
AVG_MONTHLY_MARKER = "Average monthly price"


# ---------------------------------------------------------------- sentinel policy
#
# Literal null-ish STRINGS that the scraper wrote into otherwise-populated
# fields. This map is deliberately scoped per (entity, column). A global
# sentinel list -- which is what `pandas.read_csv` applies by default -- would
# corrupt this dataset:
#
#   * reviews.comments contains 8 reviews whose text a guest genuinely typed as
#     "N/A" / "n/a" / "NA" (real reviewer names, real dates, real listings).
#     pandas nulls all 8. We keep them. `comments` has ZERO true nulls.
#   * listings.host_verifications holds the literal 4-char string "None" in all
#     490 rows -- a Python `None` that was str()'d during scraping. It is an
#     artifact, so it IS normalised to null. But that is a decision about one
#     column, made once, not a blanket rule.
#   * listings.host_about holds "" (quoted empty) in 79 rows; empty means absent.
#
SENTINELS: dict[str, dict[str, tuple[str, ...]]] = {
    "listings_detailed": {
        "host_verifications": ("None",),   # scraper serialised Python None
        "host_about": ("",),               # quoted empty == absent
        "host_location": ("",),
        "description": ("",),
        "neighborhood_overview": ("",),
    },
    # reviews_detailed: intentionally empty. Do NOT normalise `comments`.
    "reviews_detailed": {},
    "calendar": {},
    "neighbourhoods": {},
}


def normalize_sentinels(df: pl.DataFrame, entity: str) -> pl.DataFrame:
    """Map per-column literal sentinel strings to null. Raw stays verbatim."""
    rules = SENTINELS.get(entity, {})
    exprs = [
        pl.when(pl.col(c).is_in(list(vals))).then(None).otherwise(pl.col(c)).alias(c)
        for c, vals in rules.items() if c in df.columns
    ]
    return df.with_columns(exprs) if exprs else df


def _have(df: pl.DataFrame, *cols: str) -> bool:
    return all(c in df.columns for c in cols)


def _cast_if_present(df: pl.DataFrame, mapping: dict[str, pl.DataType]) -> pl.DataFrame:
    """[DQ-7] Cities differ in available columns -- never assume a column exists.

    Non-key columns cast leniently: a malformed measure becomes null and is
    caught by the profile. Keys are handled by `_cast_keys` instead.
    """
    exprs = [pl.col(c).cast(t, strict=False).alias(c) for c, t in mapping.items() if c in df.columns]
    return df.with_columns(exprs) if exprs else df


class KeyCastError(ValueError):
    """A key column contains a value that is not a valid identifier."""


def _cast_keys(df: pl.DataFrame, keys: dict[str, pl.DataType]) -> pl.DataFrame:
    """Cast identifier columns STRICTLY.

    A lenient cast turns an unparseable `listing_id` into null, which then
    collapses every bad row into a single null group. `align_calendar_windows`
    would compute its canonical window from that phantom group and produce a
    silently wrong -- but structurally valid -- result. Keys fail loudly.
    """
    out = df
    for col, dtype in keys.items():
        if col not in out.columns:
            continue
        before_null = out[col].null_count()
        cast = out[col].cast(dtype, strict=False)
        introduced = cast.null_count() - before_null
        if introduced:
            bad = out.filter(cast.is_null() & out[col].is_not_null())[col].head(5).to_list()
            raise KeyCastError(
                f"{introduced} value(s) in key column {col!r} are not {dtype}. "
                f"Examples: {bad}. Refusing to null a key."
            )
        out = out.with_columns(cast.alias(col))
    return out


def drop_orphans(child: pl.DataFrame, col: str, parent_ids: set) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Split a child table into (rows whose FK resolves, rows whose FK does not).

    Orphans are never silently discarded -- the caller writes them to
    meta.reject and records the count. Inside Airbnb's Amsterdam export ships a
    detailed listings file missing 96 listings that the calendar and reviews
    still reference; loading those facts would leave dangling listing_keys.
    """
    keep = pl.col(col).is_in(list(parent_ids))
    return child.filter(keep), child.filter(~keep)


# --------------------------------------------------------------------- dedupe

def dedupe(df: pl.DataFrame, keys: list[str], *, order_by: str = "_row_ordinal") -> pl.DataFrame:
    """Keep the last occurrence per key. Deterministic via _row_ordinal."""
    keys = [k for k in keys if k in df.columns]
    if not keys:
        return df
    sort_col = order_by if order_by in df.columns else keys[0]
    return df.sort(sort_col).unique(subset=keys, keep="last", maintain_order=True)


# ---------------------------------------------------------------------- clean

def parse_money(col: str) -> pl.Expr:
    """`"$1,701.00"` -> 1701.0.

    The dictionary calls the `$` a "technical artifact of the export". It is,
    but the thousands separator is not -- 4 Albany listings exceed $1,000 and a
    naive `lstrip('$')` + cast yields null for every one of them.
    """
    return (
        pl.col(col)
        .str.replace_all(r"[$,]", "")
        .cast(pl.Float64, strict=False)
    )


def tf_to_bool(col: str) -> pl.Expr:
    return pl.when(pl.col(col) == "t").then(True) \
             .when(pl.col(col) == "f").then(False) \
             .otherwise(None).alias(col)


# Unicode bidirectional formatting controls (LRM/RLM, the LRE..RLO embeddings,
# and the U+2066..U+2069 isolates). Airbnb's UI wraps some display names in
# FIRST STRONG ISOLATE / POP DIRECTIONAL ISOLATE and the scraper captured them.
# In Albany exactly one host is affected -- and it is the LARGEST host, with 29
# listings, so it is the one any host-concentration analysis will name. The
# characters are zero-width, so `'⁨Premier Stay Co.⁩' != 'Premier Stay Co.'`
# while looking identical in every terminal and BI tool.
_BIDI = r"[‎‏‪-‮⁦-⁩]"

# Text columns where the value is an identifier a human will read, compare or
# group by. NOT applied to free text (description, comments) -- there the
# controls are part of what the author wrote.
_BIDI_COLUMNS = ("host_name", "name", "neighbourhood_cleansed", "host_location")


def strip_bidi(col: str) -> pl.Expr:
    return pl.col(col).str.replace_all(_BIDI, "").str.strip_chars().alias(col)


_BATH_NUM = re.compile(r"^\s*([\d.]+)")


def _parse_bathrooms_text(txt: str | None) -> tuple[float | None, bool | None]:
    """`bathrooms_text` encodes shared/private, which the numeric column discards.
    `Half-bath` -> 0.5. 45 Albany listings have a null `bathrooms` but a populated
    `bathrooms_text`."""
    if not txt:
        return None, None
    low = txt.lower()
    shared = "shared" in low
    if "half" in low:
        return 0.5, shared
    m = _BATH_NUM.match(txt)
    return (float(m.group(1)) if m else None), shared


def clean_listings(df: pl.DataFrame) -> pl.DataFrame:
    df = _cast_keys(df, {"id": pl.Int64, "host_id": pl.Int64,
                         "host_profile_id": pl.Int64, "scrape_id": pl.Int64})
    df = _cast_if_present(df, {
        "accommodates": pl.Int32, "bedrooms": pl.Int32, "beds": pl.Int32,
        "bathrooms": pl.Float64,
        "minimum_nights": pl.Int32, "maximum_nights": pl.Int32,
        "availability_30": pl.Int32, "availability_60": pl.Int32,
        "availability_90": pl.Int32, "availability_365": pl.Int32,
        "availability_eoy": pl.Int32,
        "number_of_reviews": pl.Int32, "number_of_reviews_ltm": pl.Int32,
        "number_of_reviews_l30d": pl.Int32, "number_of_reviews_ly": pl.Int32,
        "estimated_occupancy_l365d": pl.Int32, "estimated_revenue_l365d": pl.Float64,
        "reviews_per_month": pl.Float64,
        "review_scores_rating": pl.Float64, "review_scores_accuracy": pl.Float64,
        "review_scores_cleanliness": pl.Float64, "review_scores_checkin": pl.Float64,
        "review_scores_communication": pl.Float64, "review_scores_location": pl.Float64,
        "review_scores_value": pl.Float64,
        "latitude": pl.Float64, "longitude": pl.Float64,
        "host_listings_count": pl.Int32,
        "calculated_host_listings_count": pl.Int32,
        "calculated_host_listings_count_entire_homes": pl.Int32,
        "calculated_host_listings_count_private_rooms": pl.Int32,
        "calculated_host_listings_count_shared_rooms": pl.Int32,
        "hosts_time_as_host_years": pl.Int32, "hosts_time_as_host_months": pl.Int32,
        "hosts_time_as_user_years": pl.Int32, "hosts_time_as_user_months": pl.Int32,
        "price_quote_total_price": pl.Float64, "price_quote_price_per_night": pl.Float64,
    })

    if "price" in df.columns:
        df = df.with_columns(parse_money("price").alias("price_num"))

    # [3.2] Coordinate precision: 5 decimals is ~1.1 m, past which Airbnb's own
    # jitter (they fuzz exact locations) makes further digits noise, not signal.
    for c in ("latitude", "longitude"):
        if c in df.columns:
            df = df.with_columns(pl.col(c).round(5))

    # Zero-width bidi controls silently split a host into two identities.
    df = df.with_columns([strip_bidi(c) for c in _BIDI_COLUMNS if c in df.columns])

    for c in ("host_is_superhost", "host_has_profile_pic", "host_identity_verified",
              "has_availability", "instant_bookable"):
        if c in df.columns:
            df = df.with_columns(tf_to_bool(c))

    for c in ("first_review", "last_review", "last_scraped", "calendar_last_scraped",
              "price_quote_checkin_date", "price_quote_checkout_date"):
        if c in df.columns:
            df = df.with_columns(pl.col(c).str.to_date("%Y-%m-%d", strict=False).alias(c))

    # [DQ-2] 1125 is a platform sentinel, not a host choice.
    if "maximum_nights" in df.columns:
        df = df.with_columns(
            pl.when(pl.col("maximum_nights") == MAX_NIGHTS_SENTINEL)
              .then(None).otherwise(pl.col("maximum_nights"))
              .alias("maximum_nights"),
            (pl.col("maximum_nights") == MAX_NIGHTS_SENTINEL).alias("maximum_nights_is_sentinel"),
        )

    if "bathrooms_text" in df.columns:
        parsed = [_parse_bathrooms_text(t) for t in df["bathrooms_text"].to_list()]
        df = df.with_columns(
            pl.Series("bathrooms_text_num", [p[0] for p in parsed], dtype=pl.Float64),
            pl.Series("bathrooms_is_shared", [p[1] for p in parsed], dtype=pl.Boolean),
        )
        # prefer the numeric column, fall back to the parsed text
        if "bathrooms" in df.columns:
            df = df.with_columns(
                pl.coalesce([pl.col("bathrooms"), pl.col("bathrooms_text_num")]).alias("bathrooms_num")
            )

    return df


_HTML = re.compile(r"<[^>]+>")


def clean_reviews(df: pl.DataFrame) -> pl.DataFrame:
    df = _cast_keys(df, {"id": pl.Int64, "listing_id": pl.Int64, "reviewer_id": pl.Int64})
    if "date" in df.columns:
        df = df.with_columns(pl.col("date").str.to_date("%Y-%m-%d", strict=False))
    if "comments" in df.columns:
        # 2,510 Albany comments carry <br /> tags; 51 carry carriage returns.
        df = df.with_columns(
            pl.col("comments").str.replace_all(r"<[^>]+>", " ")
              .str.replace_all(r"[\r\n]+", " ")
              .str.strip_chars()
              .alias("comment_text"),
            pl.col("comments").str.contains("<[a-zA-Z/]").fill_null(False).alias("has_html"),
            pl.col("comments").str.len_chars().alias("comment_length"),
        )
    return df


def clean_calendar(df: pl.DataFrame) -> pl.DataFrame:
    df = _cast_keys(df, {"listing_id": pl.Int64})
    df = _cast_if_present(df, {"minimum_nights": pl.Int32, "maximum_nights": pl.Int32})
    df = df.with_columns(pl.col("date").str.to_date("%Y-%m-%d", strict=False))
    if "available" in df.columns:
        df = df.with_columns(tf_to_bool("available").alias("is_available"))
    if "maximum_nights" in df.columns:
        df = df.with_columns(
            (pl.col("maximum_nights") == MAX_NIGHTS_SENTINEL).alias("maximum_nights_is_sentinel"),
            pl.when(pl.col("maximum_nights") == MAX_NIGHTS_SENTINEL)
              .then(None).otherwise(pl.col("maximum_nights")).alias("maximum_nights"),
        )
    return df


def clean_neighbourhoods(df: pl.DataFrame) -> pl.DataFrame:
    """Drop the trailing all-null row produced by the source's trailing `,\\n`."""
    return df.filter(pl.col("neighbourhood").is_not_null())


# ------------------------------------------------------------ [DQ-4] alignment

@dataclass(frozen=True)
class CanonicalWindow:
    start: str
    end: str
    n_cohorts: int
    n_dates_union: int
    n_dates_canonical: int


def align_calendar_windows(cal: pl.DataFrame, *, assert_dense: bool = True
                           ) -> tuple[pl.DataFrame, CanonicalWindow]:
    """[DQ-4] Listings do not share a calendar window.

    Albany: 456 `city scrape` listings run 2026-06-16..2027-06-15 and 34
    `previous scrape` listings run 2026-06-22..2027-06-21. Each listing has
    exactly 365 rows, but the union spans 371 distinct dates. A naive
    `GROUP BY date` therefore silently mixes 456-listing days with 490-listing
    days at the edges.

    We compute the canonical window as the intersection of every listing's
    window, tag each row with its cohort and day_offset, and assert that every
    canonical date is covered by exactly n_listings rows.
    """
    bounds = cal.group_by("listing_id").agg(
        pl.col("date").min().alias("win_start"),
        pl.col("date").max().alias("win_end"),
    )

    canon_start = bounds["win_start"].max()   # latest start
    canon_end = bounds["win_end"].min()       # earliest end
    if canon_start > canon_end:
        raise ValueError(
            f"Calendar cohorts do not overlap: latest start {canon_start} > "
            f"earliest end {canon_end}. Cannot form a canonical window."
        )

    # cohort = distinct (win_start, win_end) pair, numbered by start date
    cohorts = (bounds.select("win_start", "win_end").unique()
               .sort("win_start", "win_end")
               .with_row_index("cohort_id"))
    bounds = bounds.join(cohorts, on=["win_start", "win_end"], how="left")

    out = (
        cal.join(bounds, on="listing_id", how="left")
        .with_columns(
            (pl.col("date") - pl.col("win_start")).dt.total_days()
                .cast(pl.Int16).alias("day_offset"),
            pl.col("date").is_between(canon_start, canon_end).alias("is_in_canonical_window"),
            pl.col("cohort_id").cast(pl.Int16),
        )
        .drop("win_start", "win_end")
    )

    n_listings = cal["listing_id"].n_unique()
    canon = out.filter(pl.col("is_in_canonical_window"))
    per_date = canon.group_by("date").len()
    bad = per_date.filter(pl.col("len") != n_listings)

    if assert_dense and bad.height:
        raise ValueError(
            f"Canonical window {canon_start}..{canon_end} is not dense: "
            f"{bad.height} dates do not have exactly {n_listings} listings. "
            f"Example: {bad.head(3).to_dicts()}"
        )

    win = CanonicalWindow(
        start=str(canon_start), end=str(canon_end),
        n_cohorts=cohorts.height,
        n_dates_union=cal["date"].n_unique(),
        n_dates_canonical=canon["date"].n_unique(),
    )
    return out, win


# ---------------------------------------------------- [DQ-3] price-quote enrichment

def _parse_quote(raw: str | None) -> dict:
    """Decode one `price_quote_raw` payload.

    `price` is NOT a uniform nightly rate. It is the `price_per_night` of a live
    booking quote whose stay window varies per listing (Albany: 1..90 nights
    across 88 distinct check-in dates). When the quote returns an
    "Average monthly price" line item the value is a long-stay discounted rate:
    those 47 listings have a median price of $71.82 against $157.00 for the
    rest. Blending them drags the city mean from $189.40 to $177.13.
    """
    empty = {
        "quote_present": False, "quote_is_available": None, "quote_currency": None,
        "is_avg_monthly": None, "discount_kind": None,
    }
    if not raw:
        return empty
    try:
        q = json.loads(raw)["quote"]
    except (json.JSONDecodeError, KeyError, TypeError):
        return empty

    items = q.get("raw_price_line_items") or []
    descs = {i.get("description", "") for i in items}

    discount = None
    for marker, kind in _DISCOUNT_PRIORITY:
        if marker in descs:
            discount = kind
            break

    return {
        "quote_present": True,
        "quote_is_available": q.get("is_available"),
        "quote_currency": q.get("currency"),
        "is_avg_monthly": AVG_MONTHLY_MARKER in descs,
        "discount_kind": discount or "none",
    }


def enrich_price_quote(df: pl.DataFrame) -> pl.DataFrame:
    """Produce the flags that make `fact_price_quote` safe to query.

    [DQ-7] If a city/vintage lacks `price_quote_raw` entirely, we do NOT crash
    and we do NOT silently claim the prices are comparable. We set
    `quote_metadata_available = false` and leave `is_avg_monthly` null, so a
    downstream `WHERE is_price_comparable` returns nothing rather than
    returning something wrong.
    """
    has_raw = "price_quote_raw" in df.columns
    n = df.height

    if has_raw:
        parsed = [_parse_quote(r) for r in df["price_quote_raw"].to_list()]
    else:
        parsed = [_parse_quote(None)] * n

    df = df.with_columns(
        pl.Series("quote_metadata_available", [has_raw] * n, dtype=pl.Boolean),
        pl.Series("quote_present", [p["quote_present"] for p in parsed], dtype=pl.Boolean),
        pl.Series("quote_is_available", [p["quote_is_available"] for p in parsed], dtype=pl.Boolean),
        pl.Series("quote_currency", [p["quote_currency"] for p in parsed], dtype=pl.String),
        pl.Series("is_avg_monthly", [p["is_avg_monthly"] for p in parsed], dtype=pl.Boolean),
        pl.Series("discount_kind", [p["discount_kind"] for p in parsed], dtype=pl.String),
    )

    if _have(df, "price_quote_checkin_date", "price_quote_checkout_date"):
        df = df.with_columns(
            (pl.col("price_quote_checkout_date") - pl.col("price_quote_checkin_date"))
            .dt.total_days().cast(pl.Int16).alias("quote_nights")
        )
    else:
        df = df.with_columns(pl.lit(None, dtype=pl.Int16).alias("quote_nights"))

    is_prev = (pl.col("source") == "previous scrape") if "source" in df.columns else pl.lit(False)

    # A price is comparable only if: we have a value, we KNOW it is not an
    # average-monthly quote, and the row is not a stale carry-over.
    df = df.with_columns(
        is_prev.alias("is_previous_scrape"),
        (
            pl.col("price_num").is_not_null()
            & pl.col("quote_metadata_available")
            & (pl.col("is_avg_monthly") == False)  # noqa: E712 -- null stays null
            & ~is_prev
        ).fill_null(False).alias("is_price_comparable"),
    )
    return df


# ---------------------------------------------------------------- derived flags

def enrich_derived(df: pl.DataFrame, *, expected_calendar_days: int = 365) -> pl.DataFrame:
    cap = math.floor(OCCUPANCY_CAP_RATE * expected_calendar_days)   # 255 for 365

    if "estimated_occupancy_l365d" in df.columns:
        df = df.with_columns(
            (pl.col("estimated_occupancy_l365d") >= cap).alias("occupancy_at_cap"),
        )
    if "has_availability" in df.columns:
        # 5 Albany listings: the quote failed, so has_availability is null.
        # That means "unknown", NOT "unavailable" -- all 5 have availability_365 > 0.
        df = df.with_columns(pl.col("has_availability").is_null().alias("has_availability_unknown"))

    if "amenities" in df.columns:
        df = df.with_columns(
            pl.col("amenities").str.json_decode(pl.List(pl.String)).alias("amenity_list")
        )
    return df


def explode_amenities(listings: pl.DataFrame) -> pl.DataFrame:
    """listing_id x amenity, for bridge_listing_amenity."""
    if "amenity_list" not in listings.columns:
        return pl.DataFrame({"listing_id": [], "amenity_name": []},
                            schema={"listing_id": pl.Int64, "amenity_name": pl.String})
    return (listings.select("id", "amenity_list")
            .explode("amenity_list")
            .drop_nulls("amenity_list")
            .rename({"id": "listing_id", "amenity_list": "amenity_name"})
            .unique())
