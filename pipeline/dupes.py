"""Duplicate detection: deterministic and fuzzy.

Detection, not deletion. Everything here writes to `meta.duplicate_candidate`
and returns; nothing is dropped, merged, or rewritten.

That separation is the whole design. `transform.dedupe` already collapses exact
primary-key collisions on the way to the staged zone -- keeps the last row,
ordered by `_row_ordinal` so it is deterministic -- but it does so *silently*.
Nothing recorded what it removed, so nobody could tell a clean scrape from one
where upstream shipped the same listing twice. This module is what makes that
visible, and it deliberately does not act on what it finds.

Three techniques, in increasing order of how much they can be trusted:

1. `exact_key_duplicates`   -- the same `id` twice. Structural, no judgement.
2. `exact_content_duplicates` -- different ids, byte-identical everywhere else.
   Almost certainly one property listed twice.
3. `fuzzy_listing_duplicates` -- similar names, near-identical coordinates.
   A CANDIDATE. Two apartments in one building genuinely share a name and sit
   twelve metres apart, and both are real, bookable, distinct listings. Auto-
   merging these would destroy real inventory, which is why the scores go to a
   table for a human rather than to a filter.
"""

from __future__ import annotations

import math
from typing import Any, Iterator

import numpy as np
import polars as pl
from rapidfuzz import fuzz, process

# ---- fuzzy thresholds ------------------------------------------------------
# Calibrated to be conservative. A candidate a human dismisses in two seconds
# costs nothing; a false merge silently deletes a real listing forever.

NAME_MIN = 88.0          # token_set_ratio floor. "Cozy Loft Asheville" vs
                         # "Asheville Cozy Loft" scores 100 -- word order is
                         # noise here, which is why token_set and not ratio.
NEAR_METRES = 150.0      # same-name pairs must also be physically close.
SAME_HOST_MIN = 82.0     # a lower name bar is defensible when the host, room
SAME_HOST_METRES = 500.0 # type and capacity all agree: hosts reuse titles.

EARTH_RADIUS_M = 6_371_000.0

# Excluded from the content hash. `id` is what we are trying to prove differs;
# the rest vary between scrapes of the same unchanged listing and would make two
# identical properties look distinct.
_CONTENT_EXCLUDE = {"id", "scrape_id", "last_scraped", "calendar_last_scraped",
                    "calendar_updated"}


def _business_columns(df: pl.DataFrame) -> list[str]:
    return [c for c in df.columns
            if not c.startswith("_") and c not in _CONTENT_EXCLUDE]


def haversine_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Great-circle distance in metres.

    Not euclidean on degrees: a degree of longitude is 111 km at the equator and
    78 km at Antwerp's latitude, so a flat metric would quietly stretch the
    `NEAR_METRES` radius east-west by a third.
    """
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = p2 - p1
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * EARTH_RADIUS_M * math.asin(math.sqrt(a))


# ------------------------------------------------------------------ deterministic

def exact_key_duplicates(df: pl.DataFrame, keys: list[str], entity: str) -> list[dict]:
    """Rows sharing a primary key. `transform.dedupe` drops these; we count them."""
    present = [k for k in keys if k in df.columns]
    if len(present) != len(keys) or df.is_empty():
        return []

    dupes = (df.group_by(keys).len()
             .filter(pl.col("len") > 1)
             .sort("len", descending=True))

    out: list[dict] = []
    for row in dupes.iter_rows(named=True):
        key = "|".join(str(row[k]) for k in keys)
        out.append({
            "entity": entity, "method": "exact_key",
            "left_key": key, "right_key": key,
            "score": 100.0, "distance_m": None,
            "evidence": f"{row['len']} rows share {'+'.join(keys)}={key}",
        })
    return out


def exact_content_duplicates(df: pl.DataFrame, entity: str, *,
                             key: str = "id") -> list[dict]:
    """Distinct ids, identical in every business column.

    Hashed rather than self-joined: a 90-column self-join on 10k rows is a
    cartesian product waiting to happen, and the hash is one pass.

    Nulls are folded to a sentinel byte before hashing. `concat_str` propagates
    null, so without this every row containing a single null column would hash
    to null and collide with every other such row -- a spectacular false
    positive on a file whose 14 columns are all-null.
    """
    if key not in df.columns or df.height < 2:
        return []

    cols = _business_columns(df)
    if not cols:
        return []

    hashed = df.select(
        pl.col(key).cast(pl.String).alias("_key"),
        pl.concat_str([pl.col(c).cast(pl.String).fill_null("\x00") for c in cols],
                      separator="\x1f").hash().alias("_hash"),
    )

    groups = (hashed.group_by("_hash").agg(pl.col("_key"))
              .filter(pl.col("_key").list.len() > 1))

    out: list[dict] = []
    for row in groups.iter_rows(named=True):
        ids = sorted(row["_key"])
        for left, right in _pairs(ids):
            out.append({
                "entity": entity, "method": "exact_content",
                "left_key": left, "right_key": right,
                "score": 100.0, "distance_m": 0.0,
                "evidence": f"identical across {len(cols)} business columns",
            })
    return out


def _pairs(items: list[str]) -> Iterator[tuple[str, str]]:
    for i in range(len(items)):
        for j in range(i + 1, len(items)):
            yield items[i], items[j]


# ------------------------------------------------------------------------ fuzzy

def _blocks(df: pl.DataFrame) -> Iterator[pl.DataFrame]:
    """Partition before comparing. Fuzzy matching is O(n^2) in the block.

    Blocking on `neighbourhood_cleansed` because it is a closed vocabulary the
    contract already validates against neighbourhoods.csv, and because a
    duplicate listing does not move wards. Blocking on rounded coordinates would
    be tighter but splits pairs that straddle a grid line -- the classic blocking
    error, and it fails silently.
    """
    col = "neighbourhood_cleansed"
    if col not in df.columns:
        yield df
        return
    # Fill only the blocking column: `latitude`/`longitude` are Float64 by now,
    # and a blanket fill_null with a string would raise on them.
    blocked = df.with_columns(pl.col(col).fill_null("__unknown__"))
    for _, block in blocked.group_by([col], maintain_order=True):
        if block.height > 1:
            yield block


def fuzzy_listing_duplicates(listings: pl.DataFrame) -> list[dict]:
    """Near-duplicate listings: similar name, nearby coordinates.

    Two rules, and a pair qualifies on either:

      strict  name >= 88 AND within 150 m
      lenient name >= 82 AND within 500 m AND same host, room_type, accommodates

    The lenient rule exists because a host who lists "Sunny Room 1" and "Sunny
    Room 2" in one house scores in the low 80s and sits at the same coordinate.
    The strict rule alone misses them; the lenient rule alone would flag every
    pair of unrelated studios in a dense ward.

    Returns candidates. It does not merge, and callers must not.
    """
    need = {"id", "name", "latitude", "longitude"}
    if not need <= set(listings.columns) or listings.height < 2:
        return []

    df = listings.with_columns(
        pl.col("latitude").cast(pl.Float64, strict=False),
        pl.col("longitude").cast(pl.Float64, strict=False),
        pl.col("name").cast(pl.String).fill_null(""),
    ).filter(pl.col("latitude").is_not_null() & pl.col("longitude").is_not_null())

    out: list[dict] = []
    for block in _blocks(df):
        names = block["name"].to_list()
        if len(names) < 2:
            continue

        # C++ backed, releases the GIL, returns 0 below the cutoff. The cutoff is
        # the lower of the two rules -- the strict rule is applied per-pair below.
        scores = process.cdist(names, names, scorer=fuzz.token_set_ratio,
                               score_cutoff=SAME_HOST_MIN, workers=-1)

        ids = block["id"].cast(pl.String).to_list()
        lats, lons = block["latitude"].to_list(), block["longitude"].to_list()
        hosts = _col_or_none(block, "host_id")
        rooms = _col_or_none(block, "room_type")
        caps = _col_or_none(block, "accommodates")

        # upper triangle: (i, j) and (j, i) are the same pair
        for i, j in zip(*np.triu_indices(len(names), k=1)):
            score = float(scores[i][j])
            if score <= 0.0:
                continue

            dist = haversine_m(lats[i], lons[i], lats[j], lons[j])
            strict = score >= NAME_MIN and dist <= NEAR_METRES
            # `_same` rejects null == null. Two listings with no host_id recorded
            # are not "the same host", and treating them as such would fire the
            # lenient rule across every unhosted listing in the ward.
            lenient = (
                score >= SAME_HOST_MIN and dist <= SAME_HOST_METRES
                and _same(hosts, i, j) and _same(rooms, i, j) and _same(caps, i, j)
            )
            if not (strict or lenient):
                continue

            out.append({
                "entity": "listings_detailed",
                "method": "fuzzy_strict" if strict else "fuzzy_same_host",
                "left_key": ids[i], "right_key": ids[j],
                "score": round(score, 2), "distance_m": round(dist, 1),
                "evidence": f"{names[i]!r} ~ {names[j]!r}",
            })
    return out


def _col_or_none(df: pl.DataFrame, col: str) -> list[Any] | None:
    return df[col].to_list() if col in df.columns else None


def _same(values: list[Any] | None, i: int, j: int) -> bool:
    """Equal AND present. A missing column, or a null on either side, is not a match."""
    return bool(values) and values[i] is not None and values[i] == values[j]


# ------------------------------------------------------------------------ facade

def detect_all(*, listings: pl.DataFrame, calendar: pl.DataFrame,
               reviews: pl.DataFrame) -> list[dict]:
    """Every technique, over every entity that has a meaningful notion of one.

    Calendar and reviews get key checks only. A "fuzzy duplicate review" is not
    a defect -- guests write "Great stay!" thousands of times, and those are
    thousands of real reviews from real people.
    """
    findings: list[dict] = []
    findings += exact_key_duplicates(listings, ["id"], "listings_detailed")
    findings += exact_key_duplicates(calendar, ["listing_id", "date"], "calendar")
    findings += exact_key_duplicates(reviews, ["id"], "reviews_detailed")
    findings += exact_content_duplicates(listings, "listings_detailed")
    findings += fuzzy_listing_duplicates(listings)
    return findings


def summarise(findings: list[dict]) -> dict[str, int]:
    out: dict[str, int] = {}
    for f in findings:
        out[f["method"]] = out.get(f["method"], 0) + 1
    return out
