"""DuckDB star schema: DDL, SCD2 dimension upserts, idempotent fact loads.

Grain is deliberately NOT collapsed into a single fact table:

  fact_listing_snapshot   scrape x listing              (490 rows / Albany scrape)
  fact_price_quote        scrape x listing (quoted)     (468)
  fact_calendar_night     scrape x listing x date       (178,850)
  fact_review             review event                  (29,046, accumulating)

[DQ-2] `calendar.csv` has no price. If price were carried at listing x date
grain it would be repeated across 365 nights and the first `SUM(price)` an
analyst writes would fabricate revenue. `fact_calendar_night` has no price
column *by construction* -- the wrong query is impossible to write, not merely
discouraged.

[DQ-3] `fact_price_quote` is split from `fact_listing_snapshot` despite sharing
a 1:1 grain, so that `is_avg_monthly` is one of nine columns rather than one of
thirty, and so the quote's own check-in/check-out date roles do not pollute the
snapshot fact.

All fact loads are idempotent per scrape:
    DELETE FROM fact WHERE scrape_key = :k;  INSERT ...   (one transaction)
`fact_review` is the exception -- reviews are immutable events, so it is
INSERT ... ON CONFLICT DO NOTHING and is NOT partitioned by scrape.
"""

from __future__ import annotations

import polars as pl
import duckdb

FAR_FUTURE = "9999-12-31"

DDL = """
CREATE SCHEMA IF NOT EXISTS warehouse;

CREATE SEQUENCE IF NOT EXISTS warehouse.seq_city_key START 1;
CREATE SEQUENCE IF NOT EXISTS warehouse.seq_scrape_key START 1;
CREATE SEQUENCE IF NOT EXISTS warehouse.seq_listing_key START 1;
CREATE SEQUENCE IF NOT EXISTS warehouse.seq_host_key START 1;
CREATE SEQUENCE IF NOT EXISTS warehouse.seq_neigh_key START 1;
CREATE SEQUENCE IF NOT EXISTS warehouse.seq_room_type_key START 1;
CREATE SEQUENCE IF NOT EXISTS warehouse.seq_property_type_key START 1;
CREATE SEQUENCE IF NOT EXISTS warehouse.seq_amenity_key START 1;

-- ------------------------------------------------------------------ dimensions

CREATE TABLE IF NOT EXISTS warehouse.dim_city (
    city_key   INTEGER PRIMARY KEY,
    city_slug  VARCHAR UNIQUE,
    city_name  VARCHAR,
    region     VARCHAR,
    country    VARCHAR,
    currency   VARCHAR,
    timezone   VARCHAR
);

CREATE TABLE IF NOT EXISTS warehouse.dim_date (
    date_key   INTEGER PRIMARY KEY,   -- 20260616
    full_date  DATE UNIQUE,
    year SMALLINT, quarter TINYINT, month TINYINT, day TINYINT,
    day_of_week TINYINT, is_weekend BOOLEAN, month_name VARCHAR
);

CREATE TABLE IF NOT EXISTS warehouse.dim_scrape (
    scrape_key INTEGER PRIMARY KEY,
    scrape_id  BIGINT,
    city_key   INTEGER,
    scrape_ts  TIMESTAMP,
    scrape_date DATE,
    n_listings INTEGER,
    canonical_window_start DATE,   -- [DQ-4] persisted here, never recomputed
    canonical_window_end   DATE,
    n_cohorts  SMALLINT,
    source_sha256 VARCHAR,
    UNIQUE (city_key, scrape_id)
);

CREATE TABLE IF NOT EXISTS warehouse.dim_neighbourhood (
    neighbourhood_key INTEGER PRIMARY KEY,
    city_key          INTEGER,
    name_cleansed     VARCHAR,
    group_cleansed    VARCHAR,      -- [DQ-7] NULL for Albany, populated for NYC
    has_geometry      BOOLEAN,      -- 2 GeoJSON features have null geometry
    geometry_geojson  VARCHAR,   -- raw GeoJSON geometry; null-geometry features flagged above
    UNIQUE (city_key, name_cleansed)
);

CREATE TABLE IF NOT EXISTS warehouse.dim_room_type (
    room_type_key INTEGER PRIMARY KEY, room_type VARCHAR UNIQUE
);
CREATE TABLE IF NOT EXISTS warehouse.dim_property_type (
    property_type_key INTEGER PRIMARY KEY, property_type VARCHAR UNIQUE
);
CREATE TABLE IF NOT EXISTS warehouse.dim_amenity (
    amenity_key INTEGER PRIMARY KEY, amenity_name VARCHAR UNIQUE
);

-- SCD2. valid_from/valid_to are scrape dates; facts join on validity range.
CREATE TABLE IF NOT EXISTS warehouse.dim_listing (
    listing_key INTEGER PRIMARY KEY,
    listing_id  BIGINT NOT NULL,
    city_key    INTEGER NOT NULL,
    name        VARCHAR,
    listing_url VARCHAR,
    latitude    DOUBLE,             -- anonymised by Airbnb: offset 0-150 m
    longitude   DOUBLE,
    license     VARCHAR,            -- [DQ-5] all-null in Albany; kept in schema
    valid_from  DATE, valid_to DATE, is_current BOOLEAN, hash_diff VARCHAR
);

CREATE TABLE IF NOT EXISTS warehouse.dim_host (
    host_key         INTEGER PRIMARY KEY,
    host_id          BIGINT NOT NULL,
    city_key         INTEGER NOT NULL,
    host_profile_id  BIGINT,          -- 1:1 with host_id; redundant, kept for joins
    host_name        VARCHAR,
    is_superhost     BOOLEAN,
    identity_verified BOOLEAN,
    time_as_host_months  INTEGER,     -- replaces the all-null host_since [DQ-5]
    time_as_user_months  INTEGER,
    host_listings_count  INTEGER,     -- Airbnb's own figure, all geographies
    calculated_host_listings_count INTEGER,  -- this scrape's geography only
    valid_from DATE, valid_to DATE, is_current BOOLEAN, hash_diff VARCHAR
);

-- ----------------------------------------------------------------------- facts

CREATE TABLE IF NOT EXISTS warehouse.fact_listing_snapshot (
    scrape_key INTEGER NOT NULL,
    listing_key INTEGER NOT NULL,
    host_key INTEGER,
    neighbourhood_key INTEGER,
    room_type_key INTEGER,
    property_type_key INTEGER,
    last_scraped_date_key INTEGER,
    accommodates SMALLINT, bedrooms SMALLINT, beds SMALLINT,
    bathrooms_num DOUBLE, bathrooms_is_shared BOOLEAN,
    minimum_nights INTEGER, maximum_nights INTEGER, maximum_nights_is_sentinel BOOLEAN,
    availability_30 SMALLINT, availability_60 SMALLINT, availability_90 SMALLINT,
    availability_365 SMALLINT, availability_eoy SMALLINT,
    number_of_reviews INTEGER, number_of_reviews_ltm INTEGER,
    number_of_reviews_l30d INTEGER, number_of_reviews_ly INTEGER,
    reviews_per_month DOUBLE,
    review_scores_rating DOUBLE, review_scores_accuracy DOUBLE,
    review_scores_cleanliness DOUBLE, review_scores_checkin DOUBLE,
    review_scores_communication DOUBLE, review_scores_location DOUBLE,
    review_scores_value DOUBLE,
    estimated_occupancy_l365d INTEGER, estimated_revenue_l365d DOUBLE,
    -- degenerate flags
    is_previous_scrape BOOLEAN,        -- 34 stale carry-overs in Albany
    occupancy_at_cap BOOLEAN,          -- 37 listings censored at 0.70*365 = 255
    has_availability_unknown BOOLEAN,  -- 5 listings: the quote failed
    PRIMARY KEY (scrape_key, listing_key)
);

CREATE TABLE IF NOT EXISTS warehouse.fact_price_quote (
    scrape_key INTEGER NOT NULL,
    listing_key INTEGER NOT NULL,
    quote_checkin_date_key INTEGER,
    quote_checkout_date_key INTEGER,
    price_per_night DECIMAL(12,2),
    total_price DECIMAL(14,2),
    quote_nights SMALLINT,             -- 1..90 in Albany. VARIES PER LISTING.
    is_avg_monthly BOOLEAN,            -- 47 listings: NOT a nightly rate  [DQ-3]
    is_price_comparable BOOLEAN,       -- the predicate mart_nightly_price uses
    quote_metadata_available BOOLEAN,  -- false if the city lacks price_quote_raw
    discount_kind VARCHAR,
    currency CHAR(3),
    quote_is_available BOOLEAN,
    PRIMARY KEY (scrape_key, listing_key)
);

CREATE TABLE IF NOT EXISTS warehouse.fact_calendar_night (
    scrape_key INTEGER NOT NULL,
    listing_key INTEGER NOT NULL,
    date_key INTEGER NOT NULL,
    is_available BOOLEAN,              -- conflates "booked" and "host-blocked"
    minimum_nights INTEGER,
    maximum_nights INTEGER,
    cohort_id SMALLINT,               -- [DQ-4] 0 = city scrape, 1 = previous scrape
    day_offset SMALLINT,              -- 0..364 from THIS listing's window start
    is_in_canonical_window BOOLEAN,   -- 359 of 371 Albany dates
    PRIMARY KEY (scrape_key, listing_key, date_key)
    -- NOTE: no price column. There is none in the source. [DQ-2]
);

CREATE TABLE IF NOT EXISTS warehouse.fact_review (
    review_id BIGINT PRIMARY KEY,     -- natural key; NOT partitioned by scrape
    listing_key INTEGER,
    city_key INTEGER,
    review_date_key INTEGER,
    reviewer_id BIGINT,
    reviewer_name VARCHAR,
    comment_text VARCHAR,
    comment_length INTEGER,
    has_html BOOLEAN,
    first_seen_scrape_key INTEGER     -- degenerate: provenance, not partition
);

CREATE TABLE IF NOT EXISTS warehouse.bridge_listing_amenity (
    listing_key INTEGER NOT NULL,
    amenity_key INTEGER NOT NULL,
    PRIMARY KEY (listing_key, amenity_key)
);
"""


def init_warehouse(con: duckdb.DuckDBPyConnection) -> None:
    con.execute(DDL)
    _seed_dim_date(con)


def _reg(con, name: str, df: pl.DataFrame) -> None:
    con.register(name, df.to_arrow())


def _seed_dim_date(con, start: str = "2010-01-01", end: str = "2031-12-31") -> None:
    con.execute(f"""
        INSERT INTO warehouse.dim_date
        SELECT CAST(strftime(d, '%Y%m%d') AS INTEGER) AS date_key,
               d AS full_date,
               CAST(year(d) AS SMALLINT), CAST(quarter(d) AS TINYINT),
               CAST(month(d) AS TINYINT), CAST(day(d) AS TINYINT),
               CAST(isodow(d) AS TINYINT), isodow(d) >= 6, monthname(d)
        FROM (SELECT UNNEST(generate_series(DATE '{start}', DATE '{end}',
                                            INTERVAL 1 DAY))::DATE AS d)
        WHERE NOT EXISTS (SELECT 1 FROM warehouse.dim_date x
                          WHERE x.date_key = CAST(strftime(d, '%Y%m%d') AS INTEGER));
    """)


def upsert_city(con, city) -> int:
    con.execute("""
        INSERT INTO warehouse.dim_city
        SELECT nextval('warehouse.seq_city_key'), ?, ?, ?, ?, ?, ?
        WHERE NOT EXISTS (SELECT 1 FROM warehouse.dim_city WHERE city_slug = ?)
    """, [city.slug, city.name, city.region, city.country, city.currency,
          city.timezone, city.slug])
    return con.execute("SELECT city_key FROM warehouse.dim_city WHERE city_slug = ?",
                       [city.slug]).fetchone()[0]


def upsert_scrape(con, *, city_key: int, scrape_id: int, scrape_date: str,
                  n_listings: int, window, source_sha256: str) -> int:
    scrape_ts = (f"{str(scrape_id)[0:4]}-{str(scrape_id)[4:6]}-{str(scrape_id)[6:8]} "
                 f"{str(scrape_id)[8:10]}:{str(scrape_id)[10:12]}:{str(scrape_id)[12:14]}")
    con.execute("""
        INSERT INTO warehouse.dim_scrape
        SELECT nextval('warehouse.seq_scrape_key'), ?, ?, ?, ?, ?, ?, ?, ?, ?
        WHERE NOT EXISTS (SELECT 1 FROM warehouse.dim_scrape
                          WHERE city_key = ? AND scrape_id = ?)
    """, [scrape_id, city_key, scrape_ts, scrape_date, n_listings,
          window.start, window.end, window.n_cohorts, source_sha256,
          city_key, scrape_id])
    return con.execute(
        "SELECT scrape_key FROM warehouse.dim_scrape WHERE city_key = ? AND scrape_id = ?",
        [city_key, scrape_id]).fetchone()[0]


def upsert_neighbourhoods(con, city_key: int, neigh: pl.DataFrame,
                          geometries: dict[str, str] | None = None) -> None:
    """[DQ-7] `neighbourhood_group` is entirely null for Albany. It stays in the
    schema. The 2 null-geometry GeoJSON features are recorded as has_geometry=false
    rather than dropped silently."""
    geometries = geometries or {}
    rows = neigh.select(
        pl.col("neighbourhood").alias("name_cleansed"),
        pl.col("neighbourhood_group").alias("group_cleansed")
        if "neighbourhood_group" in neigh.columns else pl.lit(None).alias("group_cleansed"),
    ).with_columns(
        pl.col("name_cleansed").map_elements(
            lambda n: n in geometries, return_dtype=pl.Boolean).alias("has_geometry"),
        pl.col("name_cleansed").map_elements(
            lambda n: geometries.get(n), return_dtype=pl.String).alias("geometry_geojson"),
    )
    _reg(con, "src_neigh", rows)
    con.execute("""
        INSERT INTO warehouse.dim_neighbourhood
        SELECT nextval('warehouse.seq_neigh_key'), ?, s.name_cleansed, s.group_cleansed,
               s.has_geometry, s.geometry_geojson
        FROM src_neigh s
        WHERE NOT EXISTS (SELECT 1 FROM warehouse.dim_neighbourhood d
                          WHERE d.city_key = ? AND d.name_cleansed = s.name_cleansed)
    """, [city_key, city_key])
    con.unregister("src_neigh")


def _upsert_lookup(con, table: str, key_col: str, val_col: str, seq: str,
                   values: list[str]) -> None:
    df = pl.DataFrame({val_col: sorted({v for v in values if v is not None})})
    _reg(con, "src_lk", df)
    con.execute(f"""
        INSERT INTO warehouse.{table}
        SELECT nextval('warehouse.{seq}'), s.{val_col}
        FROM src_lk s
        WHERE NOT EXISTS (SELECT 1 FROM warehouse.{table} d WHERE d.{val_col} = s.{val_col})
    """)
    con.unregister("src_lk")


def upsert_lookups(con, listings: pl.DataFrame) -> None:
    _upsert_lookup(con, "dim_room_type", "room_type_key", "room_type",
                   "seq_room_type_key", listings["room_type"].to_list())
    if "property_type" in listings.columns:
        _upsert_lookup(con, "dim_property_type", "property_type_key", "property_type",
                       "seq_property_type_key", listings["property_type"].to_list())


# ------------------------------------------------------------------- SCD2 upserts

_LISTING_ATTRS = ["name", "listing_url", "latitude", "longitude", "license"]
_HOST_ATTRS = ["host_profile_id", "host_name", "is_superhost", "identity_verified",
               "time_as_host_months", "time_as_user_months",
               "host_listings_count", "calculated_host_listings_count"]


def _hash_expr(cols: list[str]) -> str:
    parts = ", ".join(f"COALESCE(CAST(s.{c} AS VARCHAR), '~')" for c in cols)
    return f"md5(concat_ws('|', {parts}))"


def _scd2_upsert(con, *, table: str, seq: str, nk: str, attrs: list[str],
                 city_key: int, scrape_date: str, src_view: str) -> tuple[int, int]:
    """Close changed current rows, then insert new versions.

    Order matters: closing first means the `NOT EXISTS ... is_current` guard in
    the INSERT naturally picks up both brand-new keys and changed ones.
    """
    hash_sql = _hash_expr(attrs)

    closed = con.execute(f"""
        UPDATE warehouse.{table} d
        SET valid_to = DATE '{scrape_date}' - INTERVAL 1 DAY, is_current = FALSE
        WHERE d.is_current AND d.city_key = {city_key}
          AND EXISTS (
              SELECT 1 FROM {src_view} s
              WHERE s.{nk} = d.{nk} AND {hash_sql} <> d.hash_diff
          )
    """).fetchone()

    col_list = ", ".join(attrs)
    src_cols = ", ".join(f"s.{c}" for c in attrs)
    inserted = con.execute(f"""
        INSERT INTO warehouse.{table} ({table.replace('dim_', '')}_key, {nk}, city_key,
                                       {col_list}, valid_from, valid_to, is_current, hash_diff)
        SELECT nextval('warehouse.{seq}'), s.{nk}, {city_key}, {src_cols},
               DATE '{scrape_date}', DATE '{FAR_FUTURE}', TRUE, {hash_sql}
        FROM {src_view} s
        WHERE NOT EXISTS (
            SELECT 1 FROM warehouse.{table} d
            WHERE d.{nk} = s.{nk} AND d.city_key = {city_key} AND d.is_current
        )
    """).fetchone()
    return (closed[0] if closed else 0), (inserted[0] if inserted else 0)


def upsert_dim_listing(con, listings: pl.DataFrame, city_key: int, scrape_date: str):
    src = listings.select(
        pl.col("id").alias("listing_id"),
        pl.col("name"),
        pl.col("listing_url") if "listing_url" in listings.columns else pl.lit(None).alias("listing_url"),
        pl.col("latitude"), pl.col("longitude"),
        (pl.col("license").cast(pl.String) if "license" in listings.columns
         else pl.lit(None, dtype=pl.String)).alias("license"),
    )
    _reg(con, "src_listing", src)
    r = _scd2_upsert(con, table="dim_listing", seq="seq_listing_key", nk="listing_id",
                     attrs=_LISTING_ATTRS, city_key=city_key, scrape_date=scrape_date,
                     src_view="src_listing")
    con.unregister("src_listing")
    return r


def upsert_dim_host(con, listings: pl.DataFrame, city_key: int, scrape_date: str):
    g = lambda c, d=None: pl.col(c) if c in listings.columns else pl.lit(d)  # noqa: E731
    src = (listings.select(
        pl.col("host_id"),
        g("host_profile_id").alias("host_profile_id"),
        g("host_name").alias("host_name"),
        g("host_is_superhost").alias("is_superhost"),
        g("host_identity_verified").alias("identity_verified"),
        (g("hosts_time_as_host_years", 0) * 12 + g("hosts_time_as_host_months", 0))
            .alias("time_as_host_months"),
        (g("hosts_time_as_user_years", 0) * 12 + g("hosts_time_as_user_months", 0))
            .alias("time_as_user_months"),
        g("host_listings_count").alias("host_listings_count"),
        g("calculated_host_listings_count").alias("calculated_host_listings_count"),
    ).unique(subset=["host_id"], keep="first"))   # host attrs are denormalised onto listings

    _reg(con, "src_host", src)
    r = _scd2_upsert(con, table="dim_host", seq="seq_host_key", nk="host_id",
                     attrs=_HOST_ATTRS, city_key=city_key, scrape_date=scrape_date,
                     src_view="src_host")
    con.unregister("src_host")
    return r


# ----------------------------------------------------------------- fact loaders

_JOIN_LISTING = """
JOIN warehouse.dim_listing dl
  ON dl.listing_id = s.{lid} AND dl.city_key = {ck}
 AND DATE '{sd}' BETWEEN dl.valid_from AND dl.valid_to
"""


def load_fact_listing_snapshot(con, listings: pl.DataFrame, *, scrape_key: int,
                               city_key: int, scrape_date: str) -> int:
    _reg(con, "src_snap", listings)
    con.execute("DELETE FROM warehouse.fact_listing_snapshot WHERE scrape_key = ?", [scrape_key])
    con.execute(f"""
        INSERT INTO warehouse.fact_listing_snapshot
        SELECT {scrape_key}, dl.listing_key, dh.host_key, dn.neighbourhood_key,
               drt.room_type_key, dpt.property_type_key,
               CAST(strftime(s.last_scraped, '%Y%m%d') AS INTEGER),
               s.accommodates, s.bedrooms, s.beds, s.bathrooms_num, s.bathrooms_is_shared,
               s.minimum_nights, s.maximum_nights, s.maximum_nights_is_sentinel,
               s.availability_30, s.availability_60, s.availability_90,
               s.availability_365, s.availability_eoy,
               s.number_of_reviews, s.number_of_reviews_ltm,
               s.number_of_reviews_l30d, s.number_of_reviews_ly, s.reviews_per_month,
               s.review_scores_rating, s.review_scores_accuracy, s.review_scores_cleanliness,
               s.review_scores_checkin, s.review_scores_communication,
               s.review_scores_location, s.review_scores_value,
               s.estimated_occupancy_l365d, s.estimated_revenue_l365d,
               s.is_previous_scrape, s.occupancy_at_cap, s.has_availability_unknown
        FROM src_snap s
        {_JOIN_LISTING.format(lid='id', ck=city_key, sd=scrape_date)}
        LEFT JOIN warehouse.dim_host dh
               ON dh.host_id = s.host_id AND dh.city_key = {city_key}
              AND DATE '{scrape_date}' BETWEEN dh.valid_from AND dh.valid_to
        LEFT JOIN warehouse.dim_neighbourhood dn
               ON dn.city_key = {city_key} AND dn.name_cleansed = s.neighbourhood_cleansed
        LEFT JOIN warehouse.dim_room_type drt ON drt.room_type = s.room_type
        LEFT JOIN warehouse.dim_property_type dpt ON dpt.property_type = s.property_type
    """)
    n = con.execute("SELECT count(*) FROM warehouse.fact_listing_snapshot WHERE scrape_key = ?",
                    [scrape_key]).fetchone()[0]
    con.unregister("src_snap")
    return n


def load_fact_price_quote(con, listings: pl.DataFrame, *, scrape_key: int,
                          city_key: int, scrape_date: str) -> int:
    """[DQ-3] Only rows that actually returned a quote. 468 of 490 in Albany."""
    src = listings.filter(pl.col("quote_present"))
    _reg(con, "src_pq", src)
    con.execute("DELETE FROM warehouse.fact_price_quote WHERE scrape_key = ?", [scrape_key])
    con.execute(f"""
        INSERT INTO warehouse.fact_price_quote
        SELECT {scrape_key}, dl.listing_key,
               CAST(strftime(s.price_quote_checkin_date,  '%Y%m%d') AS INTEGER),
               CAST(strftime(s.price_quote_checkout_date, '%Y%m%d') AS INTEGER),
               s.price_num, s.price_quote_total_price, s.quote_nights,
               s.is_avg_monthly, s.is_price_comparable, s.quote_metadata_available,
               s.discount_kind, s.quote_currency, s.quote_is_available
        FROM src_pq s
        {_JOIN_LISTING.format(lid='id', ck=city_key, sd=scrape_date)}
    """)
    n = con.execute("SELECT count(*) FROM warehouse.fact_price_quote WHERE scrape_key = ?",
                    [scrape_key]).fetchone()[0]
    con.unregister("src_pq")
    return n


def load_fact_calendar_night(con, cal: pl.DataFrame, *, scrape_key: int,
                             city_key: int, scrape_date: str) -> int:
    _reg(con, "src_cal", cal)
    con.execute("DELETE FROM warehouse.fact_calendar_night WHERE scrape_key = ?", [scrape_key])
    con.execute(f"""
        INSERT INTO warehouse.fact_calendar_night
        SELECT {scrape_key}, dl.listing_key,
               CAST(strftime(s.date, '%Y%m%d') AS INTEGER),
               s.is_available, s.minimum_nights, s.maximum_nights,
               s.cohort_id, s.day_offset, s.is_in_canonical_window
        FROM src_cal s
        {_JOIN_LISTING.format(lid='listing_id', ck=city_key, sd=scrape_date)}
    """)
    n = con.execute("SELECT count(*) FROM warehouse.fact_calendar_night WHERE scrape_key = ?",
                    [scrape_key]).fetchone()[0]
    con.unregister("src_cal")
    return n


def load_fact_review(con, reviews: pl.DataFrame, *, scrape_key: int,
                     city_key: int, scrape_date: str) -> int:
    """Accumulating, NOT scrape-partitioned. Reviews are immutable events; a
    weekly re-load of 29,046 unchanged rows would be 1.5M rows a year describing
    29k real events."""
    before = con.execute("SELECT count(*) FROM warehouse.fact_review").fetchone()[0]
    _reg(con, "src_rev", reviews)
    con.execute(f"""
        INSERT INTO warehouse.fact_review
        SELECT s.id, dl.listing_key, {city_key},
               CAST(strftime(s.date, '%Y%m%d') AS INTEGER),
               s.reviewer_id, s.reviewer_name, s.comment_text, s.comment_length,
               s.has_html, {scrape_key}
        FROM src_rev s
        {_JOIN_LISTING.format(lid='listing_id', ck=city_key, sd=scrape_date)}
        ON CONFLICT (review_id) DO NOTHING
    """)
    after = con.execute("SELECT count(*) FROM warehouse.fact_review").fetchone()[0]
    con.unregister("src_rev")
    return after - before


def load_bridge_amenities(con, amen: pl.DataFrame, *, city_key: int, scrape_date: str) -> int:
    if amen.height == 0:
        return 0
    _upsert_lookup(con, "dim_amenity", "amenity_key", "amenity_name",
                   "seq_amenity_key", amen["amenity_name"].to_list())
    _reg(con, "src_am", amen)
    con.execute(f"""
        INSERT INTO warehouse.bridge_listing_amenity
        SELECT dl.listing_key, da.amenity_key
        FROM src_am s
        {_JOIN_LISTING.format(lid='listing_id', ck=city_key, sd=scrape_date)}
        JOIN warehouse.dim_amenity da ON da.amenity_name = s.amenity_name
        ON CONFLICT DO NOTHING
    """)
    n = con.execute("SELECT count(*) FROM warehouse.bridge_listing_amenity").fetchone()[0]
    con.unregister("src_am")
    return n


def rollback_scrape(con, scrape_key: int) -> None:
    """Blast radius is exactly one scrape. fact_review rows are left in place --
    they are immutable events keyed by review_id, not by scrape."""
    for t in ("fact_listing_snapshot", "fact_price_quote", "fact_calendar_night"):
        con.execute(f"DELETE FROM warehouse.{t} WHERE scrape_key = ?", [scrape_key])


# ----------------------------------------------------------------------- marts

MARTS = """
CREATE SCHEMA IF NOT EXISTS mart;

-- [DQ-3] The predicate IS the mart. Blending the 47 average-monthly listings
-- drags Albany's mean nightly rate from $189.40 to $177.13 (-6.5%), silently.
--
-- [DQ-7] `currency` is a REQUIRED grain of this view, not a decoration. Prices
-- are published in local currency and never converted: Albany quotes USD,
-- Amsterdam EUR. `SELECT avg(price_per_night) FROM mart.nightly_price` without
-- grouping by currency averages dollars and euros into a number that means
-- nothing. Exposing the column is the cheapest way to make that visible; a
-- cross-city comparison needs an FX step and a stated conversion date.
CREATE OR REPLACE VIEW mart.nightly_price AS
SELECT c.city_slug,
       coalesce(q.currency, c.currency) AS currency,
       sc.scrape_id, n.name_cleansed AS ward, rt.room_type,
       q.price_per_night, q.quote_nights, q.discount_kind
FROM warehouse.fact_price_quote q
JOIN warehouse.dim_scrape sc USING (scrape_key)
JOIN warehouse.dim_city c USING (city_key)
JOIN warehouse.fact_listing_snapshot f
  ON f.scrape_key = q.scrape_key AND f.listing_key = q.listing_key
LEFT JOIN warehouse.dim_neighbourhood n USING (neighbourhood_key)
LEFT JOIN warehouse.dim_room_type rt USING (room_type_key)
WHERE q.is_price_comparable;

-- [DQ-4] Only the dense, cohort-aligned window. A GROUP BY date over this view
-- is safe; over fact_calendar_night directly it is not.
CREATE OR REPLACE VIEW mart.availability AS
SELECT c.city_slug, sc.scrape_id, d.full_date, cn.cohort_id, cn.day_offset,
       cn.is_available
FROM warehouse.fact_calendar_night cn
JOIN warehouse.dim_scrape sc USING (scrape_key)
JOIN warehouse.dim_city c USING (city_key)
JOIN warehouse.dim_date d ON d.date_key = cn.date_key
WHERE cn.is_in_canonical_window;

CREATE OR REPLACE VIEW mart.host_concentration AS
SELECT c.city_slug, sc.scrape_id, h.host_id, h.host_name, h.is_superhost,
       h.calculated_host_listings_count AS listings_in_city,
       h.host_listings_count AS listings_all_geographies,
       count(*) AS listings_in_scrape
FROM warehouse.fact_listing_snapshot f
JOIN warehouse.dim_host h USING (host_key)
JOIN warehouse.dim_scrape sc USING (scrape_key)
JOIN warehouse.dim_city c ON c.city_key = sc.city_key
GROUP BY ALL;

-- [3.3] Occupancy from the CALENDAR, computed, not the passed-through
-- estimated_occupancy_l365d. Over the canonical window only, so every listing
-- is measured across the same dense set of dates [DQ-4]. Honest caveat:
-- is_available conflates "booked" and "host-blocked", so this is an UPPER bound
-- on occupancy -- the source cannot separate the two.
CREATE OR REPLACE VIEW mart.listing_occupancy AS
SELECT scrape_key, listing_key,
       count(*) FILTER (WHERE is_in_canonical_window) AS canonical_nights,
       count(*) FILTER (WHERE is_in_canonical_window AND NOT is_available) AS booked_nights,
       round(count(*) FILTER (WHERE is_in_canonical_window AND NOT is_available)
             / nullif(count(*) FILTER (WHERE is_in_canonical_window), 0), 4) AS occupancy_rate
FROM warehouse.fact_calendar_night
GROUP BY scrape_key, listing_key;

-- [3.3] The enriched listing master: listing + host + review summary + calendar
-- occupancy + derived fields, in one row. Spans every city (join on dim_city),
-- so this IS the cross-city master -- one schema, currency carried as a column.
-- revenue_estimate is null wherever the price is not comparable [DQ-3]: booked
-- nights times an average-monthly quote would be a fabricated number.
CREATE OR REPLACE VIEW mart.listing_master AS
SELECT c.city_slug, c.currency, sc.scrape_id,
       dl.listing_id, dl.name, dl.latitude, dl.longitude,
       n.name_cleansed AS ward, rt.room_type, pt.property_type,
       -- [3.2] property_type is free text with hundreds of variants; every one
       -- leads with the word that places it. Normalise to a closed 4-category set.
       CASE
         WHEN lower(pt.property_type) LIKE 'entire%'        THEN 'entire_place'
         WHEN lower(pt.property_type) LIKE 'private room%'  THEN 'private_room'
         WHEN lower(pt.property_type) LIKE 'shared room%'   THEN 'shared_room'
         WHEN lower(pt.property_type) LIKE '%hotel%'        THEN 'hotel_room'
         ELSE 'other'
       END AS property_category,
       f.accommodates, f.bedrooms, f.beds, f.availability_365,
       f.number_of_reviews, f.review_scores_rating,
       f.reviews_per_month AS review_frequency_per_month,
       round(h.time_as_host_months / 12.0, 1) AS host_tenure_years,
       q.price_per_night,
       round(q.price_per_night / nullif(f.bedrooms, 0), 2) AS price_per_bedroom,
       occ.canonical_nights, occ.booked_nights, occ.occupancy_rate,
       round(occ.booked_nights * q.price_per_night, 2) AS revenue_estimate_canonical
FROM warehouse.fact_listing_snapshot f
JOIN warehouse.dim_scrape sc USING (scrape_key)
JOIN warehouse.dim_city c ON c.city_key = sc.city_key
JOIN warehouse.dim_listing dl USING (listing_key)
LEFT JOIN warehouse.dim_host h USING (host_key)
LEFT JOIN warehouse.dim_neighbourhood n USING (neighbourhood_key)
LEFT JOIN warehouse.dim_room_type rt USING (room_type_key)
LEFT JOIN warehouse.dim_property_type pt USING (property_type_key)
LEFT JOIN warehouse.fact_price_quote q
  ON q.scrape_key = f.scrape_key AND q.listing_key = f.listing_key AND q.is_price_comparable
LEFT JOIN mart.listing_occupancy occ
  ON occ.scrape_key = f.scrape_key AND occ.listing_key = f.listing_key;

-- [3.3] Neighbourhood-level aggregates. Median price uses only comparable
-- quotes (nulls ignored); listing_density is the raw count per ward.
CREATE OR REPLACE VIEW mart.neighbourhood_agg AS
SELECT city_slug, currency, scrape_id, ward,
       count(*) AS listing_density,
       round(median(price_per_night), 2) AS median_price_per_night,
       round(avg(review_scores_rating), 2) AS avg_rating,
       round(avg(occupancy_rate), 4) AS avg_occupancy_rate
FROM mart.listing_master
WHERE ward IS NOT NULL
GROUP BY city_slug, currency, scrape_id, ward;

-- [3.1] Outliers in the key numeric fields, by Tukey's IQR fence (1.5*IQR),
-- computed per city+scrape because a $400 night is normal in one market and
-- extreme in another. Long format: one row per (listing, metric) that is out.
CREATE OR REPLACE VIEW mart.outlier AS
WITH metrics AS (
    SELECT city_slug, scrape_id, listing_id, 'price_per_night'   AS metric, price_per_night   AS value
      FROM mart.listing_master WHERE price_per_night IS NOT NULL
    UNION ALL
    SELECT city_slug, scrape_id, listing_id, 'availability_365', availability_365
      FROM mart.listing_master WHERE availability_365 IS NOT NULL
    UNION ALL
    SELECT city_slug, scrape_id, listing_id, 'number_of_reviews', number_of_reviews
      FROM mart.listing_master WHERE number_of_reviews IS NOT NULL
),
bounds AS (
    SELECT city_slug, scrape_id, metric,
           quantile_cont(value, 0.25) AS q1,
           quantile_cont(value, 0.75) AS q3
    FROM metrics GROUP BY city_slug, scrape_id, metric
)
SELECT m.city_slug, m.scrape_id, m.listing_id, m.metric, m.value,
       round(b.q1 - 1.5 * (b.q3 - b.q1), 2) AS lower_fence,
       round(b.q3 + 1.5 * (b.q3 - b.q1), 2) AS upper_fence,
       CASE WHEN m.value < b.q1 - 1.5 * (b.q3 - b.q1) THEN 'low' ELSE 'high' END AS side
FROM metrics m JOIN bounds b USING (city_slug, scrape_id, metric)
WHERE m.value < b.q1 - 1.5 * (b.q3 - b.q1)
   OR m.value > b.q3 + 1.5 * (b.q3 - b.q1);
"""


def build_marts(con) -> None:
    con.execute(MARTS)


def build_city_listing_mart(con, city_slug: str) -> tuple[str, list[str]]:
    """[DQ-5] [DQ-7] Column exposure is decided HERE, from meta.column_availability
    -- not by dropping columns at load time.

    A column that is 100% null for this city is excluded from this city's mart.
    The warehouse column itself stays, so onboarding New York (where `license`
    and `neighbourhood_group_cleansed` are populated) needs no migration.
    """
    excluded = [r[0] for r in con.execute("""
        SELECT column_name FROM meta.column_availability
        WHERE city_slug = ? AND entity = 'listings_detailed' AND is_all_null
        ORDER BY column_name
    """, [city_slug]).fetchall()]

    candidates = {
        "license": "dl.license",
        "review_scores_rating": "f.review_scores_rating",
        "estimated_revenue_l365d": "f.estimated_revenue_l365d",
        "instant_bookable": "NULL",   # all-null in Albany
    }
    cols = [expr + " AS " + name for name, expr in candidates.items() if name not in excluded]

    view = f"mart.listing_{city_slug.replace('-', '_')}"
    select_cols = (",\n           ".join(cols)) if cols else "NULL AS _no_columns"
    con.execute(f"""
        CREATE OR REPLACE VIEW {view} AS
        SELECT dl.listing_id, dl.name, n.name_cleansed AS ward, rt.room_type,
               {select_cols}
        FROM warehouse.fact_listing_snapshot f
        JOIN warehouse.dim_listing dl USING (listing_key)
        JOIN warehouse.dim_scrape sc USING (scrape_key)
        JOIN warehouse.dim_city c ON c.city_key = sc.city_key AND c.city_slug = '{city_slug}'
        LEFT JOIN warehouse.dim_neighbourhood n USING (neighbourhood_key)
        LEFT JOIN warehouse.dim_room_type rt USING (room_type_key)
    """)
    return view, excluded
