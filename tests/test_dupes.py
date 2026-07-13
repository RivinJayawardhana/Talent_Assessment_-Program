"""Duplicate detection: deterministic and fuzzy.

The rule these tests enforce is that detection never becomes deletion, and that
a candidate is never promoted to a certainty. Two apartments in one building
genuinely share a name and sit twelve metres apart. Both are real.
"""

from __future__ import annotations

import polars as pl
import pytest

from pipeline import dupes


def _listings(rows: list[dict]) -> pl.DataFrame:
    """Raw-zone shape: every column String, as read_csv_strict leaves it."""
    cols = ["id", "name", "latitude", "longitude", "host_id", "room_type",
            "accommodates", "neighbourhood_cleansed"]
    data = {c: [str(r.get(c)) if r.get(c) is not None else None for r in rows] for c in cols}
    return pl.DataFrame(data, schema={c: pl.String for c in cols})


# ------------------------------------------------------------------- haversine

def test_haversine_is_not_euclidean_on_degrees():
    """A degree of longitude is ~111 km at the equator, ~69 km at Asheville.
    A flat metric would stretch the NEAR_METRES radius east-west by a third."""
    at_equator = dupes.haversine_m(0.0, 0.0, 0.0, 1.0)
    at_asheville = dupes.haversine_m(35.6, 0.0, 35.6, 1.0)
    assert at_equator == pytest.approx(111_195, rel=0.01)
    assert at_asheville < at_equator * 0.85


def test_haversine_zero_distance():
    assert dupes.haversine_m(35.6, -82.5, 35.6, -82.5) == pytest.approx(0.0, abs=1e-6)


# ------------------------------------------------------------ deterministic: key

def test_exact_key_duplicates_are_counted_not_dropped():
    df = _listings([{"id": "1"}, {"id": "1"}, {"id": "2"}])
    found = dupes.exact_key_duplicates(df, ["id"], "listings_detailed")
    assert len(found) == 1
    assert found[0]["method"] == "exact_key"
    assert "2 rows share id=1" in found[0]["evidence"]
    assert df.height == 3          # nothing removed


def test_exact_key_on_composite_key():
    cal = pl.DataFrame({"listing_id": ["1", "1", "2"], "date": ["2026-06-16"] * 3},
                       schema={"listing_id": pl.String, "date": pl.String})
    found = dupes.exact_key_duplicates(cal, ["listing_id", "date"], "calendar")
    assert len(found) == 1 and found[0]["left_key"] == "1|2026-06-16"


def test_exact_key_missing_column_is_silent():
    assert dupes.exact_key_duplicates(pl.DataFrame({"x": [1]}), ["id"], "e") == []


# -------------------------------------------------------- deterministic: content

def test_exact_content_duplicates_ignore_the_id():
    rows = [
        {"id": "1", "name": "Loft", "latitude": "35.6", "longitude": "-82.5"},
        {"id": "2", "name": "Loft", "latitude": "35.6", "longitude": "-82.5"},
        {"id": "3", "name": "Other", "latitude": "35.7", "longitude": "-82.4"},
    ]
    found = dupes.exact_content_duplicates(_listings(rows), "listings_detailed")
    assert len(found) == 1
    assert {found[0]["left_key"], found[0]["right_key"]} == {"1", "2"}
    assert found[0]["method"] == "exact_content"


def test_null_columns_do_not_collide_into_one_giant_duplicate_group():
    """`concat_str` propagates null: without the sentinel fill, every row holding
    a single null hashes to null and collides with every other such row.

    Albany's listings file has 14 all-null columns. Get this wrong and the tool
    reports all 490 listings as mutual duplicates -- 119,805 pairs -- on a file
    with none.
    """
    rows = [
        {"id": "1", "name": "A", "latitude": "35.6", "longitude": "-82.5", "host_id": None},
        {"id": "2", "name": "B", "latitude": "35.7", "longitude": "-82.4", "host_id": None},
    ]
    assert dupes.exact_content_duplicates(_listings(rows), "listings_detailed") == []


def test_exact_content_needs_two_rows():
    assert dupes.exact_content_duplicates(_listings([{"id": "1"}]), "e") == []


# ------------------------------------------------------------------------ fuzzy

def _pair(name_a, name_b, *, lat_b="35.60000", lon_b="-82.50000", **kw) -> list[dict]:
    a = {"id": "1", "name": name_a, "latitude": "35.60000", "longitude": "-82.50000",
         "host_id": "h1", "room_type": "Entire home/apt", "accommodates": "4",
         "neighbourhood_cleansed": "28801"}
    b = {**a, "id": "2", "name": name_b, "latitude": lat_b, "longitude": lon_b, **kw}
    return dupes.fuzzy_listing_duplicates(_listings([a, b]))


def test_word_order_is_noise_so_token_set_not_plain_ratio():
    """"Cozy Loft Asheville" vs "Asheville Cozy Loft" is the same listing.
    A plain edit ratio scores these in the 60s and misses them entirely."""
    found = _pair("Cozy Loft Asheville", "Asheville Cozy Loft")
    assert len(found) == 1
    assert found[0]["method"] == "fuzzy_strict"
    assert found[0]["score"] == 100.0


def test_identical_names_far_apart_are_not_duplicates():
    """Every city has three listings called "Downtown Studio". Distance is what
    separates a duplicate from a naming convention."""
    assert _pair("Downtown Studio", "Downtown Studio",
                 lat_b="35.70000", lon_b="-82.40000") == []


def test_sibling_rooms_at_one_address_are_caught_by_the_strict_rule():
    """"Sunny Room 1" / "Sunny Room 2" token_set_ratio to ~91, above NAME_MIN.
    At zero distance the strict rule already has them."""
    found = _pair("Sunny Room 1", "Sunny Room 2")
    assert len(found) == 1
    assert found[0]["method"] == "fuzzy_strict"
    assert found[0]["distance_m"] == pytest.approx(0.0, abs=1.0)


# 0.0027 deg of latitude is ~300 m: beyond NEAR_METRES (150), inside
# SAME_HOST_METRES (500). This is the band where the two rules differ, and
# distance -- not the name score -- is what the lenient rule actually relaxes.
_300M_NORTH = "35.60270"


def test_same_host_across_the_street_is_caught_only_by_the_lenient_rule():
    found = _pair("Sunny Room 1", "Sunny Room 2", lat_b=_300M_NORTH)
    assert len(found) == 1
    assert found[0]["method"] == "fuzzy_same_host"
    assert found[0]["distance_m"] == pytest.approx(300, rel=0.1)


def test_lenient_rule_requires_the_host_to_actually_match():
    """Same names, same 300 m gap, different host -> two real listings."""
    assert _pair("Sunny Room 1", "Sunny Room 2", lat_b=_300M_NORTH, host_id="h2") == []


def test_lenient_rule_requires_the_room_type_to_match():
    assert _pair("Sunny Room 1", "Sunny Room 2", lat_b=_300M_NORTH,
                 room_type="Private room") == []


def test_null_host_ids_are_not_the_same_host():
    """`None == None` is True in Python. If the lenient rule believed that, it
    would fire across every listing in a ward whose host_id is missing.

    Both rows carry a null host, which is the case that would actually collide.
    """
    a = {"id": "1", "name": "Sunny Room 1", "latitude": "35.60000",
         "longitude": "-82.50000", "host_id": None, "room_type": "Entire home/apt",
         "accommodates": "4", "neighbourhood_cleansed": "28801"}
    b = {**a, "id": "2", "name": "Sunny Room 2", "latitude": _300M_NORTH}
    assert dupes.fuzzy_listing_duplicates(_listings([a, b])) == []


def test_same_helper_rejects_nulls_and_missing_columns():
    assert dupes._same(["a", "a"], 0, 1) is True
    assert dupes._same(["a", "b"], 0, 1) is False
    assert dupes._same([None, None], 0, 1) is False
    assert dupes._same(None, 0, 1) is False


def test_unrelated_names_at_one_address_are_not_duplicates():
    assert _pair("Cozy Loft", "Industrial Warehouse Space") == []


def test_blocking_confines_comparison_to_a_ward():
    """Two identical listings in different wards are never compared. A duplicate
    listing does not move ward, and the block keeps fuzzy matching tractable."""
    a = {"id": "1", "name": "Cozy Loft", "latitude": "35.60000", "longitude": "-82.50000",
         "host_id": "h1", "room_type": "Entire home/apt", "accommodates": "4",
         "neighbourhood_cleansed": "28801"}
    b = {**a, "id": "2", "neighbourhood_cleansed": "28804"}
    assert dupes.fuzzy_listing_duplicates(_listings([a, b])) == []


def test_rows_without_coordinates_are_skipped_not_crashed():
    a = {"id": "1", "name": "Loft", "latitude": None, "longitude": None,
         "neighbourhood_cleansed": "28801"}
    b = {**a, "id": "2"}
    assert dupes.fuzzy_listing_duplicates(_listings([a, b])) == []


# ------------------------------------------------------------------------ facade

def test_detect_all_never_mutates_its_inputs():
    listings = _listings([{"id": "1", "name": "A", "latitude": "35.6", "longitude": "-82.5"},
                          {"id": "1", "name": "A", "latitude": "35.6", "longitude": "-82.5"}])
    cal = pl.DataFrame({"listing_id": ["1"], "date": ["2026-06-16"]},
                       schema={"listing_id": pl.String, "date": pl.String})
    rev = pl.DataFrame({"id": ["9"], "listing_id": ["1"]},
                       schema={"id": pl.String, "listing_id": pl.String})

    before = listings.height
    found = dupes.detect_all(listings=listings, calendar=cal, reviews=rev)
    assert listings.height == before                    # detection, not deletion
    assert dupes.summarise(found)["exact_key"] == 1


def test_summarise_counts_by_method():
    assert dupes.summarise([{"method": "exact_key"}, {"method": "exact_key"},
                            {"method": "fuzzy_strict"}]) == {"exact_key": 2, "fuzzy_strict": 1}
