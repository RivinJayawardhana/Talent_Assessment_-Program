"""The 3.3 enrichment and 3.1 outlier marts.

These are SQL views over the star schema, so the test seeds a minimal warehouse
-- two listings, a handful of calendar nights -- and asserts the arithmetic:
occupancy from the calendar, revenue only where the price is comparable, IQR
fences per city.
"""

from __future__ import annotations

import duckdb
import pytest

from pipeline import warehouse


@pytest.fixture()
def con(tmp_path):
    c = duckdb.connect(str(tmp_path / "wh.duckdb"))
    warehouse.init_warehouse(c)
    warehouse.build_marts(c)          # init_warehouse does NOT build the views
    _seed(c)
    yield c
    c.close()


def _seed(con):
    con.execute("INSERT INTO warehouse.dim_city VALUES (1,'austin','Austin','TX','US','USD','America/Chicago')")
    con.execute("INSERT INTO warehouse.dim_scrape (scrape_key,scrape_id,city_key) VALUES (1,20260622,1)")
    # two listings: #1 comparable price + partial occupancy, #2 non-comparable price
    con.execute("INSERT INTO warehouse.dim_listing (listing_key,listing_id,city_key,name) "
                "VALUES (1,101,1,'A'),(2,102,1,'B')")
    con.execute("INSERT INTO warehouse.dim_host (host_key,host_id,city_key,host_name,time_as_host_months) "
                "VALUES (1,9,1,'H',36)")
    # snapshot: bedrooms, reviews, availability for the derived + outlier fields
    con.execute("""INSERT INTO warehouse.fact_listing_snapshot
        (scrape_key,listing_key,host_key,accommodates,bedrooms,availability_365,
         number_of_reviews,review_scores_rating,reviews_per_month)
        VALUES (1,1,1,4,2,100,10,4.8,1.2),
               (1,2,1,2,1,300,500,4.0,9.9)""")   # #2: 500 reviews = a high outlier
    # price: #1 comparable at 200, #2 present but NOT comparable
    con.execute("""INSERT INTO warehouse.fact_price_quote
        (scrape_key,listing_key,price_per_night,is_price_comparable,currency)
        VALUES (1,1,200.0,true,'USD'),
               (1,2,999.0,false,'USD')""")
    # calendar: listing #1 has 4 canonical nights, 3 booked (is_available=false)
    con.execute("INSERT INTO warehouse.dim_date (date_key,full_date) VALUES "
                "(1,'2026-06-22'),(2,'2026-06-23'),(3,'2026-06-24'),(4,'2026-06-25')")
    for dk, avail in [(1, False), (2, False), (3, False), (4, True)]:
        con.execute("INSERT INTO warehouse.fact_calendar_night "
                    "(scrape_key,listing_key,date_key,is_available,is_in_canonical_window) "
                    f"VALUES (1,1,{dk},{avail},true)")


def test_occupancy_is_booked_over_canonical_nights(con):
    row = con.execute("SELECT canonical_nights, booked_nights, occupancy_rate "
                      "FROM mart.listing_occupancy WHERE listing_key = 1").fetchone()
    assert row == (4, 3, 0.75)


def test_revenue_is_null_when_price_is_not_comparable(con):
    # listing #1: comparable price -> revenue = 3 booked * 200
    r1 = con.execute("SELECT revenue_estimate_canonical FROM mart.listing_master "
                     "WHERE listing_id = 101").fetchone()[0]
    assert r1 == 600.0
    # listing #2: price present but NOT comparable -> price and revenue both null
    r2 = con.execute("SELECT price_per_night, revenue_estimate_canonical "
                     "FROM mart.listing_master WHERE listing_id = 102").fetchone()
    assert r2 == (None, None)


def test_derived_fields(con):
    row = con.execute("SELECT host_tenure_years, price_per_bedroom, review_frequency_per_month "
                      "FROM mart.listing_master WHERE listing_id = 101").fetchone()
    assert row == (3.0, 100.0, 1.2)      # 36mo/12, 200/2 bedrooms, reviews_per_month


def test_price_per_bedroom_guards_zero_bedrooms(con):
    con.execute("UPDATE warehouse.fact_listing_snapshot SET bedrooms = 0 WHERE listing_key = 1")
    ppb = con.execute("SELECT price_per_bedroom FROM mart.listing_master "
                      "WHERE listing_id = 101").fetchone()[0]
    assert ppb is None                    # divide-by-zero guarded to null, not error


def test_property_category_normalises_free_text(con):
    con.execute("INSERT INTO warehouse.dim_property_type VALUES (1,'Entire rental unit')")
    con.execute("UPDATE warehouse.fact_listing_snapshot SET property_type_key = 1 WHERE listing_key = 1")
    cat = con.execute("SELECT property_category FROM mart.listing_master "
                      "WHERE listing_id = 101").fetchone()[0]
    assert cat == "entire_place"


def test_outlier_flags_the_high_review_count(con):
    # only two listings, so IQR is degenerate, but 500 vs 10 must land on the
    # high side of the number_of_reviews fence
    rows = con.execute("SELECT listing_id, metric, side FROM mart.outlier "
                       "WHERE metric = 'number_of_reviews'").fetchall()
    assert (102, "number_of_reviews", "high") in rows


def test_neighbourhood_agg_counts_and_medians(con):
    con.execute("INSERT INTO warehouse.dim_neighbourhood (neighbourhood_key,city_key,name_cleansed) "
                "VALUES (1,1,'Downtown')")
    con.execute("UPDATE warehouse.fact_listing_snapshot SET neighbourhood_key = 1")
    row = con.execute("SELECT ward, listing_density, median_price_per_night "
                      "FROM mart.neighbourhood_agg").fetchone()
    assert row[0] == "Downtown"
    assert row[1] == 2                    # both listings in the ward
    assert row[2] == 200.0                # only #1 has a comparable price
