# Data Dictionary & Source Assessment
## Inside Airbnb — Albany, New York — 16 June 2026 scrape

*Prepared 9 July 2026. Every figure below was computed directly from the seven files in this directory; nothing is carried over from the published Inside Airbnb documentation without being checked against the data.*

---

## 1. Executive summary

The directory holds one city, **Albany, NY**, captured by Inside Airbnb with `scrape_id` `20260616211424` (16 June 2026, 21:14:24 UTC). It covers **490 listings, 186 hosts, 29,046 reviews, and 178,850 calendar-nights**.

Five findings materially change how the data should be handled, and each is expanded below:

1. **The two `listings` files are mislabelled.** `listings(detailed).csv` holds the 19-column *summary* schema; plain `listings.csv` holds the 90-column *detailed* schema. Anyone who trusts the filenames will load the wrong file.
2. **`calendar.csv` has no `price` or `adjusted_price` column.** The official schema includes both. Nightly and seasonal price analysis is therefore impossible from the calendar; price exists only as a single snapshot per listing.
3. **`price` is not a nightly rate for every listing.** It is scraped from a live booking quote whose stay window varies from 1 to 90 nights. For 47 listings the quote returns an *average monthly price*, so their `price` is a long-stay discounted rate, not a nightly one.
4. **The calendar windows are not aligned across listings.** Each listing has exactly 365 rows, but 34 listings begin their window on 22 June rather than 16 June. Any calendar-date cross-section is therefore missing 34 listings at each end.
5. **Fourteen of the 90 detailed columns are entirely empty**, including `host_since`, `host_response_rate`, `host_acceptance_rate`, `host_verifications`, `license`, and `instant_bookable`. Several standard analyses (host tenure, responsiveness, regulatory compliance) cannot be run as normally specified.

Offsetting that, the referential integrity is excellent: zero orphan foreign keys, zero duplicate primary keys, a complete 490 × 365 calendar grid, and derived columns (`availability_365`, `number_of_reviews`, `first_review`, `last_review`, `estimated_revenue_l365d`) that reconcile exactly against the underlying records.

---

## 2. Business domain context

Inside Airbnb scrapes the public Airbnb website and republishes it to support research into short-term rentals' effect on housing. The entities here map onto that purpose:

**Listing** (`listings*.csv`) — one bookable unit advertised on Airbnb, keyed by the `id` in its `airbnb.com/rooms/{id}` URL. A listing is *not* a property: a host can list an entire house and a private room within it separately, and one physical address can carry several listings. The `room_type` field carries the distinction that most policy analysis turns on — an `Entire home/apt` (345 of 490, 70.4%) plausibly removes a dwelling from the long-term housing stock, whereas a `Private room` (135) is usually a spare bedroom in an occupied home. Albany also has 9 `Hotel room` listings and 1 `Shared room`.

**Host** (embedded in the listings files) — the account that owns the listing. There is no separate host table; host attributes are denormalised onto every listing row, so a host with 29 listings appears 29 times and **any host-level statistic must be computed on a de-duplicated `host_id`**. The 490 listings belong to 186 hosts. `calculated_host_listings_count` measures commercial concentration: the largest operator holds 29 Albany listings, and that host's `host_listings_count` of 42 implies 13 further listings outside the scraped geography.

**Review** (`reviews*.csv`) — one guest review, which Inside Airbnb treats as a **proxy for a completed stay**, since only guests who stayed may review. This is the foundation of the occupancy model in §6. A review is evidence of a booking, not of a booking's length or price.

**Calendar-night** (`calendar.csv`) — the advertised state of one listing on one future date. Critically, `available = f` **conflates "booked by a guest" with "blocked by the host"**; the two are indistinguishable in this data. Availability is a measure of *offered* supply, not of demand.

**Neighbourhood** (`neighbourhoods.csv`, `.geojson`) — Albany's 15 **electoral wards**, not vernacular districts. `FIRST WARD` … `FIFTEENTH WARD` are administrative units drawn for voting, so they do not correspond to how residents name their neighbourhoods (Center Square, Pine Hills, Arbor Hill), and their boundaries are redrawn after each census. Ward-level findings will not map cleanly onto neighbourhood-level narrative.

---

## 3. File inventory

| File | Rows (records) | Cols | Bytes | Actual content | Modified |
|------|---:|---:|---:|----------------|----------|
| `listings.csv` | 490 | 90 | 1,409,384 | **Detailed** listings | 24 Jun |
| `listings(detailed).csv` | 490 | 19 | 88,047 | **Summary** listings | 9 Jul |
| `calendar.csv` | 178,850 | 5 | 6,569,739 | Forward calendar, 365 d/listing | 24 Jun |
| `reviews.csv` | 29,046 | 6 | 7,455,051 | **Detailed** reviews, with text | 24 Jun |
| `reviews(summary).csv` | 29,046 | 2 | 684,990 | **Summary** reviews | 9 Jul |
| `neighbourhoods.csv` | 16 (15 real) | 2 | 240 | Ward lookup | 9 Jul |
| `neighbourhoods.geojson` | 17 features (15 real) | — | 84,787 | Ward polygons | 9 Jul |

Two mtime cohorts (24 June, 9 July) suggest the summary files were obtained in a separate download from the detailed ones. They nevertheless describe the same scrape (`scrape_id` is constant) and the same 490 listing IDs, so they are internally consistent.

**Record counts are not line counts, and there are two distinct hazards.** `listings.csv` holds 679 newline (LF) bytes for 490 records — **188 newlines are embedded inside quoted `description` / `host_about` / `amenities` fields**, so `wc -l`, `split` and `head` all corrupt it. `reviews.csv` is different: 29,047 LF bytes for 29,046 records means **zero embedded newlines**, but it carries **149 bare carriage returns (CR with no following LF)** inside quoted `comments`. `wc -l` handles that file fine; anything treating a lone `` as a line terminator (Python's text mode, old Mac-style readers) does not. Always use a real CSV parser.

---

## 4. Relationships, primary keys and foreign keys

```
                    neighbourhoods.csv          neighbourhoods.geojson
                    PK neighbourhood  ─────┐    PK properties.neighbourhood
                                           │    (15 MultiPolygon + 2 null features)
                                           │
                                           │ 1:N  (15 wards, exact match, no orphans either way)
                                           ▼
   listings.csv (DETAILED, 90 cols)   ══  listings(detailed).csv (SUMMARY, 19 cols)
   PK id (490, unique)                     PK id (490, unique) — identical ID sets
        │                                       ▲
        │  join key: detailed.neighbourhood_cleansed  ==  summary.neighbourhood
        │  (detailed.neighbourhood is 100% NULL — do not join on it)
        │
        ├──────────────► calendar.csv
        │   1:365        PK (listing_id, date) composite
        │                FK listing_id → listings.id   (490/490, 0 orphans)
        │
        └──────────────► reviews.csv  ══  reviews(summary).csv
            1:0..996     PK id (29,046, unique)     (exact projection of reviews.csv)
                         FK listing_id → listings.id (430 distinct, 0 orphans)
                         reviewer_id: 23,896 distinct — NOT a key, no reviewer table

   host is an EMBEDDED entity, not a file:
        host_id (186 distinct) ⟷ host_profile_id (186 distinct) — verified 1:1 bijection
```

**Verified key properties**

| Assertion | Result |
|---|---|
| `listings.id` unique, non-null | ✅ 490/490 |
| Detailed and summary listings share an identical `id` set | ✅ |
| `reviews.id` unique | ✅ 29,046, zero duplicates |
| `calendar` (`listing_id`,`date`) unique | ✅ zero duplicates |
| `calendar` is a complete grid | ✅ exactly 365 rows × 490 listings = 178,850 |
| `calendar.listing_id` ⊆ `listings.id` | ✅ 0 orphans |
| `reviews.listing_id` ⊆ `listings.id` | ✅ 0 orphans |
| Listings with zero reviews | 60 of 490 (12.2%) — absent from `reviews.csv` by design |
| `reviews(summary).csv` = `reviews.csv[[listing_id, date]]` | ✅ identical row-for-row |
| `host_id` ↔ `host_profile_id` | ✅ perfect 1:1, no nulls |
| Ward vocabulary across all four sources | ✅ same 15 values, no orphans in any direction |

**`host_profile_id` is redundant.** It is a newer 19-digit Airbnb identifier that maps one-to-one onto the legacy `host_id`. Use `host_id` as the host key; it is shorter, and it is the identifier that appears in `host_url`.

**Cross-file derived-column reconciliation** — all exact:

| Derived column | Reconciles against | Result |
|---|---|---|
| `availability_365` | count of `available='t'` in `calendar.csv` | 490/490 exact |
| `number_of_reviews` | row count per listing in `reviews.csv` | 490/490 exact |
| `first_review` / `last_review` | min/max review date | 430/430 exact |
| `reviews_per_month` | null exactly when `number_of_reviews` = 0 | ✅ |
| `estimated_revenue_l365d` | `round(estimated_occupancy_l365d × price)` | max deviation 0.50 |
| `calculated_host_listings_count` | listings per `host_id` in this file | 186/186 exact |

---

## 5. Column-level schema

*Types are logical, inferred from content; `Null %` and ranges are measured. "empty" means the column is present but 100% null.*

#### `listings.csv` — 490 rows x 90 columns
**Contains the DETAILED schema despite its name.**

| # | Column | Type | Null % | Distinct | Range / values | Sample value |
|--:|--------|------|-------:|---------:|----------------|--------------|
| 1 | `id` | integer | 0.0 | 490 | 2,992,450 – 1,701,482,737,257,369,614 (med 1,112,066,972,9… | 2992450 |
| 2 | `listing_url` | URL (string) | 0.0 | 490 | 490 distinct | https://www.airbnb.com/rooms/2992450 |
| 3 | `scrape_id` | integer | 0.0 | 1 | 20,260,616,211,424 – 20,260,616,211,424 (med 20,260,616,21… | 20260616211424 |
| 4 | `last_scraped` | date (ISO) | 0.0 | 2 | 2026-06-16 – 2026-06-22 | 2026-06-16 |
| 5 | `source` | string | 0.0 | 2 | `city scrape`, `previous scrape` | city scrape |
| 6 | `name` | string | 0.0 | 489 | 489 distinct | Luxury 2 bedroom apartment |
| 7 | `description` | string | 1.8 | 420 | 420 distinct | The apartment is located in a quiet neighborhood . Fully f… |
| 8 | `neighborhood_overview` | empty | 100.0 | 0 | — (all null) | — |
| 9 | `picture_url` | URL (string) | 0.0 | 482 | 482 distinct | https://a0.muscache.com/pictures/44627226/0e72c75c_origina… |
| 10 | `host_id` | integer | 0.0 | 186 | 649,068 – 1,676,922,675,439,893,386 (med 232,967,878) | 4621559 |
| 11 | `host_url` | URL (string) | 0.0 | 186 | 186 distinct | https://www.airbnb.com/users/show/4621559 |
| 12 | `host_profile_id` | integer | 0.0 | 186 | 1,462,517,583,121,314,645 – 1,676,923,224,672,492,325 (med… | 1462661762635155041 |
| 13 | `host_profile_url` | URL (string) | 0.0 | 186 | 186 distinct | https://www.airbnb.com/users/profile/1462661762635155041 |
| 14 | `host_name` | string | 0.0 | 169 | 169 distinct | Kenneth |
| 15 | `host_since` | empty | 100.0 | 0 | — (all null) | — |
| 16 | `hosts_time_as_user_years` | integer | 0.0 | 16 | 0 – 15 (med 7) | 13 |
| 17 | `hosts_time_as_user_months` | integer | 0.0 | 12 | 0 – 11 (med 6) | 5 |
| 18 | `hosts_time_as_host_years` | integer | 0.0 | 13 | 0 – 13 (med 4) | 13 |
| 19 | `hosts_time_as_host_months` | integer | 0.0 | 12 | 0 – 11 (med 7) | 4 |
| 20 | `host_location` | string | 29.0 | 31 | 31 distinct | New York, NY |
| 21 | `host_about` | string | 46.9 | 95 | 95 distinct | I am a real down to earth & cool person. |
| 22 | `host_response_time` | empty | 100.0 | 0 | — (all null) | — |
| 23 | `host_response_rate` | empty | 100.0 | 0 | — (all null) | — |
| 24 | `host_acceptance_rate` | empty | 100.0 | 0 | — (all null) | — |
| 25 | `host_is_superhost` | boolean (t/f) | 0.0 | 2 | `f`, `t` | f |
| 26 | `host_thumbnail_url` | empty | 100.0 | 0 | — (all null) | — |
| 27 | `host_picture_url` | URL (string) | 0.0 | 183 | 183 distinct | https://a0.muscache.com/im/users/4621559/profile_pic/13630… |
| 28 | `host_neighbourhood` | empty | 100.0 | 0 | — (all null) | — |
| 29 | `host_listings_count` | integer | 0.0 | 24 | 1 – 1,658 (med 6) | 1 |
| 30 | `host_total_listings_count` | empty | 100.0 | 0 | — (all null) | — |
| 31 | `host_verifications` | string (constant) | 0.0 | 1 | literal `None` in all 490 rows — scraper artifact | None |
| 32 | `host_has_profile_pic` | boolean (t/f) | 0.0 | 2 | `f`, `t` | t |
| 33 | `host_identity_verified` | boolean (t/f) | 0.0 | 2 | `f`, `t` | t |
| 34 | `neighbourhood` | empty | 100.0 | 0 | — (all null) | — |
| 35 | `neighbourhood_cleansed` | string | 0.0 | 15 | 15 distinct | THIRD WARD |
| 36 | `neighbourhood_group_cleansed` | empty | 100.0 | 0 | — (all null) | — |
| 37 | `latitude` | float | 0.0 | 459 | 42.63 – 42.71 (med 42.66) | 42.65789 |
| 38 | `longitude` | float | 0.0 | 469 | -73.88 – -73.74 (med -73.77) | -73.7537 |
| 39 | `property_type` | string | 0.0 | 21 | 21 distinct | Entire rental unit |
| 40 | `room_type` | string | 0.0 | 4 | `Entire home/apt`, `Hotel room`, `Private room`, `Shared r… | Entire home/apt |
| 41 | `accommodates` | integer | 0.0 | 14 | 1 – 16 (med 2) | 4 |
| 42 | `bathrooms` | float | 9.2 | 10 | 0.50 – 7 (med 1) | 1.0 |
| 43 | `bathrooms_text` | string | 0.8 | 18 | 18 distinct | 1 bath |
| 44 | `bedrooms` | float | 22.9 | 9 | 1 – 9 (med 1) | 2.0 |
| 45 | `beds` | float | 9.0 | 9 | 1 – 10 (med 1) | 2.0 |
| 46 | `amenities` | JSON array (string) | 0.0 | 474 | 474 distinct | ["Kitchen", "Essentials", "Heating", "Wifi", "Smoke alarm"… |
| 47 | `price` | currency (string) | 6.5 | 322 | 322 distinct | $80.43 |
| 48 | `price_quote_checkin_date` | date (ISO) | 4.5 | 88 | 2026-06-16 – 2027-05-01 | 2027-03-31 |
| 49 | `price_quote_checkout_date` | date (ISO) | 4.5 | 107 | 2026-06-17 – 2027-05-02 | 2027-04-28 |
| 50 | `price_quote_total_price` | float | 6.5 | 321 | 34.92 – 5,427.64 (med 283.50) | 2252.0 |
| 51 | `price_quote_price_per_night` | float | 6.5 | 322 | 13.18 – 1,701 (med 145.67) | 80.43 |
| 52 | `price_quote_raw` | JSON object (string) | 4.5 | 448 | 448 distinct | {"quote": {"taxes": null, "currency": "USD", "date_match":… |
| 53 | `minimum_nights` | float | 0.2 | 22 | 1 – 365 (med 1) | 28.0 |
| 54 | `maximum_nights` | float | 0.2 | 32 | 4 – 1,125 (med 365) | 1125.0 |
| 55 | `minimum_minimum_nights` | float | 0.2 | 22 | 1 – 365 (med 1) | 28.0 |
| 56 | `maximum_minimum_nights` | float | 0.2 | 23 | 1 – 365 (med 2) | 28.0 |
| 57 | `minimum_maximum_nights` | float | 0.2 | 36 | 1 – 1,125 (med 365) | 1125.0 |
| 58 | `maximum_maximum_nights` | float | 0.2 | 32 | 4 – 1,125 (med 365) | 1125.0 |
| 59 | `minimum_nights_avg_ntm` | float | 0.0 | 52 | 1 – 365 (med 2) | 28.0 |
| 60 | `maximum_nights_avg_ntm` | float | 0.0 | 41 | 4 – 1,125 (med 365) | 1125.0 |
| 61 | `calendar_updated` | empty | 100.0 | 0 | — (all null) | — |
| 62 | `has_availability` | boolean (t/f) | 1.0 | 1 | `t` | t |
| 63 | `availability_30` | integer | 0.0 | 31 | 0 – 30 (med 14.50) | 0 |
| 64 | `availability_60` | integer | 0.0 | 60 | 0 – 60 (med 36) | 0 |
| 65 | `availability_90` | integer | 0.0 | 86 | 0 – 90 (med 62) | 0 |
| 66 | `availability_365` | integer | 0.0 | 214 | 0 – 365 (med 284.50) | 77 |
| 67 | `calendar_last_scraped` | date (ISO) | 0.0 | 2 | 2026-06-16 – 2026-06-22 | 2026-06-16 |
| 68 | `number_of_reviews` | integer | 0.0 | 150 | 0 – 996 (med 15) | 9 |
| 69 | `number_of_reviews_ltm` | integer | 0.0 | 67 | 0 – 116 (med 5) | 0 |
| 70 | `number_of_reviews_l30d` | integer | 0.0 | 13 | 0 – 13 (med 0) | 0 |
| 71 | `availability_eoy` | integer | 0.0 | 146 | 0 – 199 (med 162) | 0 |
| 72 | `number_of_reviews_ly` | integer | 0.0 | 71 | 0 – 126 (med 3) | 0 |
| 73 | `estimated_occupancy_l365d` | integer | 0.0 | 58 | 0 – 255 (med 48) | 0 |
| 74 | `estimated_revenue_l365d` | float | 6.5 | 344 | 0 – 149,685 (med 5,850) | 0.0 |
| 75 | `first_review` | date (ISO) | 12.2 | 371 | 2014-07-01 – 2026-06-16 | 2014-07-01 |
| 76 | `last_review` | date (ISO) | 12.2 | 196 | 2022-08-17 – 2026-06-16 | 2022-08-17 |
| 77 | `review_scores_rating` | float | 12.2 | 73 | 1 – 5 (med 4.86) | 3.56 |
| 78 | `review_scores_accuracy` | float | 12.2 | 70 | 1 – 5 (med 4.90) | 3.44 |
| 79 | `review_scores_cleanliness` | float | 12.2 | 75 | 1 – 5 (med 4.87) | 3.56 |
| 80 | `review_scores_checkin` | float | 12.2 | 59 | 1 – 5 (med 4.94) | 4.22 |
| 81 | `review_scores_communication` | float | 12.2 | 52 | 1 – 5 (med 4.96) | 4.56 |
| 82 | `review_scores_location` | float | 12.2 | 95 | 1 – 5 (med 4.78) | 3.22 |
| 83 | `review_scores_value` | float | 12.2 | 81 | 1 – 5 (med 4.80) | 3.67 |
| 84 | `license` | empty | 100.0 | 0 | — (all null) | — |
| 85 | `instant_bookable` | empty | 100.0 | 0 | — (all null) | — |
| 86 | `calculated_host_listings_count` | integer | 0.0 | 16 | 1 – 29 (med 5) | 1 |
| 87 | `calculated_host_listings_count_entire_homes` | integer | 0.0 | 14 | 0 – 29 (med 2) | 1 |
| 88 | `calculated_host_listings_count_private_rooms` | integer | 0.0 | 9 | 0 – 17 (med 0) | 0 |
| 89 | `calculated_host_listings_count_shared_rooms` | integer | 0.0 | 2 | 0 – 1 (med 0) | 0 |
| 90 | `reviews_per_month` | float | 12.2 | 253 | 0.04 – 10.43 (med 1.19) | 0.06 |

#### `listings(detailed).csv` — 490 rows x 19 columns
**Contains the SUMMARY schema despite its name.**

| # | Column | Type | Null % | Distinct | Range / values | Sample value |
|--:|--------|------|-------:|---------:|----------------|--------------|
| 1 | `id` | integer | 0.0 | 490 | 2,992,450 – 1,701,482,737,257,369,614 (med 1,112,066,972,9… | 2992450 |
| 2 | `name` | string | 0.0 | 489 | 489 distinct | Luxury 2 bedroom apartment |
| 3 | `host_id` | integer | 0.0 | 186 | 649,068 – 1,676,922,675,439,893,386 (med 232,967,878) | 4621559 |
| 4 | `host_profile_id` | integer | 0.0 | 186 | 1,462,517,583,121,314,645 – 1,676,923,224,672,492,325 (med… | 1462661762635155041 |
| 5 | `host_name` | string | 0.0 | 169 | 169 distinct | Kenneth |
| 6 | `neighbourhood_group` | empty | 100.0 | 0 | — (all null) | — |
| 7 | `neighbourhood` | string | 0.0 | 15 | 15 distinct | THIRD WARD |
| 8 | `latitude` | float | 0.0 | 459 | 42.63 – 42.71 (med 42.66) | 42.65789 |
| 9 | `longitude` | float | 0.0 | 469 | -73.88 – -73.74 (med -73.77) | -73.7537 |
| 10 | `room_type` | string | 0.0 | 4 | `Entire home/apt`, `Hotel room`, `Private room`, `Shared r… | Entire home/apt |
| 11 | `price` | float | 6.5 | 228 | 13 – 1,701 (med 145.50) | 80.0 |
| 12 | `minimum_nights` | float | 0.2 | 22 | 1 – 365 (med 1) | 28.0 |
| 13 | `number_of_reviews` | integer | 0.0 | 150 | 0 – 996 (med 15) | 9 |
| 14 | `last_review` | date (ISO) | 12.2 | 196 | 2022-08-17 – 2026-06-16 | 2022-08-17 |
| 15 | `reviews_per_month` | float | 12.2 | 253 | 0.04 – 10.43 (med 1.19) | 0.06 |
| 16 | `calculated_host_listings_count` | integer | 0.0 | 16 | 1 – 29 (med 5) | 1 |
| 17 | `availability_365` | integer | 0.0 | 214 | 0 – 365 (med 284.50) | 77 |
| 18 | `number_of_reviews_ltm` | integer | 0.0 | 67 | 0 – 116 (med 5) | 0 |
| 19 | `license` | empty | 100.0 | 0 | — (all null) | — |

#### `calendar.csv` — 178,850 rows x 5 columns
Note the absence of `price` / `adjusted_price`.

| # | Column | Type | Null % | Distinct | Range / values | Sample value |
|--:|--------|------|-------:|---------:|----------------|--------------|
| 1 | `listing_id` | integer | 0.0 | 490 | 2,992,450 – 1,701,482,737,257,369,614 (med 1,112,066,972,9… | 2992450 |
| 2 | `date` | date (ISO) | 0.0 | 371 | 2026-06-16 – 2027-06-21 | 2026-06-16 |
| 3 | `available` | boolean (t/f) | 0.0 | 2 | `f`, `t` | f |
| 4 | `minimum_nights` | integer | 0.0 | 24 | 1 – 365 (med 2) | 28 |
| 5 | `maximum_nights` | integer | 0.0 | 87 | 1 – 1,125 (med 365) | 1125 |

#### `reviews.csv` — 29,046 rows x 6 columns
Detailed reviews, including free-text `comments`.

| # | Column | Type | Null % | Distinct | Range / values | Sample value |
|--:|--------|------|-------:|---------:|----------------|--------------|
| 1 | `listing_id` | integer | 0.0 | 430 | 2,992,450 – 1,681,402,940,853,722,722 (med 48,052,353) | 2992450 |
| 2 | `id` | integer | 0.0 | 29,046 | 15,066,586 – 1,709,451,437,346,876,672 (med 1,025,446,272,… | 15066586 |
| 3 | `date` | date (ISO) | 0.0 | 3,579 | 2014-07-01 – 2026-06-16 | 2014-07-01 |
| 4 | `reviewer_id` | integer | 0.0 | 23,896 | 283 – 1,700,397,652,628,854,071 (med 182,419,591) | 16827297 |
| 5 | `reviewer_name` | string | 0.0 | 7,361 | 7,361 distinct | Kristen |
| 6 | `comments` | string | 0.0 | 28,100 | 28,100 distinct | Large apartment; nice kitchen and bathroom. Kenneth left d… |

#### `reviews(summary).csv` — 29,046 rows x 2 columns
Exact 2-column projection of `reviews.csv`.

| # | Column | Type | Null % | Distinct | Range / values | Sample value |
|--:|--------|------|-------:|---------:|----------------|--------------|
| 1 | `listing_id` | integer | 0.0 | 430 | 2,992,450 – 1,681,402,940,853,722,722 (med 48,052,353) | 2992450 |
| 2 | `date` | date (ISO) | 0.0 | 3,579 | 2014-07-01 – 2026-06-16 | 2014-07-01 |

#### `neighbourhoods.csv` — 16 rows x 2 columns
Row 16 is entirely blank (trailing-comma artifact).

| # | Column | Type | Null % | Distinct | Range / values | Sample value |
|--:|--------|------|-------:|---------:|----------------|--------------|
| 1 | `neighbourhood_group` | empty | 100.0 | 0 | — (all null) | — |
| 2 | `neighbourhood` | string | 6.2 | 15 | 15 distinct | EIGHTH WARD |
---

## 6. Review against the official data dictionary

Checked against the Inside Airbnb [data dictionary](https://docs.google.com/spreadsheets/d/1iWCNJcSutYqpULSQHlNyGInUvHg2BoUGoNRIGa6Szc4) and [Data Assumptions](https://insideairbnb.com/data-assumptions/) page. Three classes of divergence appear.

### 6.1 Columns present here but absent from the official dictionary

Eleven columns in `listings.csv` are not documented. They must be treated as unspecified and used with care:

| Column | Apparent meaning (inferred, not documented) |
|---|---|
| `host_profile_id`, `host_profile_url` | Newer 19-digit host identifier; 1:1 with `host_id` |
| `hosts_time_as_user_years` / `_months` | Time since the account registered — **replaces the now-empty `host_since`** |
| `hosts_time_as_host_years` / `_months` | Time since the account first hosted |
| `price_quote_checkin_date`, `price_quote_checkout_date` | Stay window the price quote was requested for |
| `price_quote_total_price`, `price_quote_price_per_night` | Quote result; `price_quote_price_per_night` equals `price` in all 458 priced rows |
| `price_quote_raw` | Full JSON quote payload, including discount line items |

A further four columns (`availability_eoy`, `number_of_reviews_ly`, `estimated_occupancy_l365d`, `estimated_revenue_l365d`) are recent Inside Airbnb additions absent from the dictionary version retrieved. Their behaviour was derived empirically and is described below.

### 6.2 Columns whose observed values contradict the dictionary

**`source`.** Documented values are `"neighbourhood search"` and `"previous scrape"`. Observed values are **`"city scrape"` (456)** and `"previous scrape"` (34). `city scrape` is undocumented; it evidently replaced `neighbourhood search`.

**`price`.** The dictionary says *"daily price in local currency. NOTE: the $ sign is a technical artifact of the export, please ignore it."* The presence of `price_quote_raw` shows this is materially incomplete — see §6.3.

**`calendar.csv` is missing documented columns.** The official calendar schema carries `price` and `adjusted_price`. Neither is present. This is the single biggest capability loss in the dataset.

### 6.3 Columns requiring special interpretation

**`price` — the most dangerous field in the dataset.**

`price` is a string with a leading `$` and thousands separators (`$1,701.00`, 4 rows have commas), so it must be parsed with `str.replace(r'[$,]','')` before arithmetic. That much is routine. The real problem is semantic. Decoding `price_quote_raw` shows `price` is the `price_per_night` returned by a **live booking quote for a specific, per-listing stay window**:

- The requested check-in date varies across **88 distinct dates**, from 2026-06-16 to 2027-05-01.
- The stay length varies from **1 night (232 listings) to 90 nights**, tracking each listing's `minimum_nights`.
- For **47 listings** the quote returns an `"Average monthly price"` line item rather than a nightly subtotal. All 47 have `minimum_nights ≥ 28`. Their median `price` is **\$71.82**, versus **\$157.00** for the other listings — they are not cheap, they are *monthly-discounted*.
- **77 quotes carry a discount** (`Monthly stay discount` 26, `Special offer` 28, `Weekly stay discount` 20, `Early booking discount` 3, `Airbnb monthly stay savings` 2).

Consequently `price` is **not comparable across listings without conditioning on stay length**. A naive "average nightly price by ward" understates any ward with long-minimum-stay listings. Either exclude the 47 average-monthly listings, or segment on `minimum_nights`.

`taxes`, `service_fee`, and `cleaning_fee` are **null in every one of the 468 quotes**. Total guest cost cannot be reconstructed; `price` is a base rate only.

**`estimated_occupancy_l365d` and `estimated_revenue_l365d`.**

Both are *modelled*, not observed. The documented "San Francisco Model" converts reviews to bookings at an assumed **50% review rate**, multiplies by an average length of stay (3 nights, or `minimum_nights` where higher), and **caps occupancy at 70%**. The data confirms the model:

- `estimated_occupancy_l365d` maxes at exactly **255 = ⌊0.70 × 365⌋**, and **37 listings sit at that cap** — their true occupancy is censored and unknowable.
- It is driven by **last-12-month** reviews: all **108 listings with `number_of_reviews_ltm = 0` have occupancy 0**, including 48 that have lifetime reviews. Occupancy 0 means "no reviews last year", not "never booked".
- `estimated_revenue_l365d = round(estimated_occupancy_l365d × price)` — verified, maximum deviation \$0.50.

Because revenue inherits `price`, it inherits every caveat above: for the 47 monthly-quoted listings, revenue is occupancy × a discounted monthly rate. **These two columns should be treated as weak indicators, never as ground truth.**

**`available` in `calendar.csv`.** Inside Airbnb states plainly that an unavailable night "may not be available because it has been booked by a guest **or blocked by the host**." The 59,832 nights marked `f` (33.5% of all nights) cannot be decomposed into demand and host behaviour. `availability_365` is therefore a measure of *offered supply*, and a low value is as consistent with an inactive host as with a popular listing.

**`latitude` / `longitude` are deliberately falsified.** Airbnb offsets published coordinates by **0–150 m** from the true address. Point-level inference (distance to a specific corner, which side of a street) is invalid; ward-level aggregation is safe because 150 m is small relative to a ward. Note the coordinates are stored at **inconsistent precision — 3 to 15 decimal places** (5 dp for 298 listings, 14 dp for 91) — which is a float-serialisation artifact and conveys no real accuracy. Fifteen listings share an exact coordinate with another listing across 10 groups; in **every group all listings belong to the same host**, so these are multi-unit operators at one address rather than a geocoding collision.

**`minimum_nights` appears in two places with different meanings.** In `listings.csv` it is the listing's headline rule; in `calendar.csv` it is the rule *for that specific date* and varies seasonally (1–365, median 2). The dictionary warns "calendar rules may differ". For any date-specific work use the calendar value.

**`maximum_nights` = 1125** for 63,746 calendar-nights. This is Airbnb's platform default sentinel (≈ 3 years), not a host's genuine choice. Treat 1125 as "no maximum set".

**`calculated_host_listings_count` vs `host_listings_count`.** The former counts listings *in this scrape* (verified exact for all 186 hosts); the latter is Airbnb's own figure across all geographies (up to 42 vs 29 here). The three `calculated_host_listings_count_{entire_homes,private_rooms,shared_rooms}` sub-counts sum to the total for 481 of 490 listings; **the 9 exceptions are exactly the 9 `Hotel room` listings**, which have no corresponding bucket. Do not assume the sub-counts are exhaustive.

**`bathrooms` vs `bathrooms_text`.** `bathrooms` (numeric) is null for 45 listings where `bathrooms_text` is populated; `bathrooms_text` additionally encodes *shared vs private* (`1 shared bath`, `1 private bath`, `Half-bath` → 0.5), which the numeric column discards. For occupancy-quality analysis, parse `bathrooms_text`.

**`availability_eoy`** ranges 0–199, and **199 is exactly the number of days from the 16 June scrape to 31 December 2026 inclusive**. It is days available in the remainder of the calendar year, so it is a shrinking window and is not comparable to any other scrape date.

---

## 7. Dataset limitations

### 7.1 Coverage gaps

**One city, one moment.** A single scrape of a single mid-size city (490 listings). There is no time series, so no before/after, no seasonality in price, and no trend in supply. Any causal claim is unavailable.

**Small n, and smaller within strata.** 490 listings across 15 wards is ~33 per ward, but the distribution is uneven, and `Shared room` has **n = 1** and `Hotel room` **n = 9**. Ward × room-type cells will frequently be empty or single-digit; do not report percentages within them.

**Survivorship bias in reviews.** `reviews.csv` holds the full review history of listings that **still existed on 16 June 2026**. Every listing that was delisted before that date — and all of its reviews — is absent. The apparent growth in reviews (29 in 2014 → 5,983 in 2025) therefore overstates market growth: early years are represented only by the listings that survived a decade. **Do not use this data to measure historical market size.**

**No listing has a `license`.** The column is 100% null, so the regulatory-compliance analysis that Inside Airbnb data is most often used for cannot be performed here.

**14 of 90 detailed columns carry no information**: `neighborhood_overview`, `host_since`, `host_response_time`, `host_response_rate`, `host_acceptance_rate`, `host_thumbnail_url`, `host_neighbourhood`, `host_total_listings_count`, `host_verifications`, `neighbourhood`, `neighbourhood_group_cleansed`, `calendar_updated`, `license`, `instant_bookable`. Host responsiveness and host tenure-by-date are unrecoverable; tenure survives only as the coarse `hosts_time_as_host_years`/`_months` pair.

Thirteen of those are genuinely empty. The fourteenth, **`host_verifications`, is not null at all — all 490 rows contain the literal 4-character string `None`**, a Python `None` that the scraper stringified on its way into the CSV. pandas hides this by coercing `"None"` to `NaN`; a stricter reader shows a fully populated column of a useless constant. Either way it carries zero information, but the two cases fail differently: a `df.dropna(axis=1, how='all')` will drop the other thirteen and keep this one.

**`neighbourhood_group` is empty everywhere** (all four sources). Albany has no borough-level tier — this is correct, not missing data, but it means the column is useless and any code expecting a two-level geography will need to handle it.

### 7.2 Scraping artifacts

**The 34 "previous scrape" listings are stale.** They were not found in the 16 June crawl and were carried over. They have `last_scraped = 2026-06-22` (six days *later* than the `scrape_id` timestamp — itself an inconsistency), their most recent review is 2026-06-08, and **24 of 34 have no price at all**. They are best understood as *listings that may have been delisted*. Include them in supply counts only if you say so explicitly; exclude them from price and availability analysis.

**The calendar windows are not aligned.**

| `source` | Calendar window | Listings |
|---|---|---|
| `city scrape` | 2026-06-16 → 2027-06-15 | 456 |
| `previous scrape` | 2026-06-22 → 2027-06-21 | 34 |

Every listing has exactly 365 rows, but the union spans **371 distinct dates**. A `GROUP BY date` over the calendar silently mixes 456-listing days with 490-listing days, and the first and last six days of the range are covered by only one cohort. **Restrict to the overlapping window 2026-06-22 … 2027-06-15 before any daily aggregation**, or aggregate by day-offset rather than by date.

**Embedded line breaks and HTML.** `listings.csv` contains 188 embedded newlines inside quoted `description` / `host_about` / `amenities` fields. `reviews.csv` contains none, but 149 bare carriage returns inside quoted `comments`. In addition, **2,510 review comments contain `<br />` HTML tags** and 6,267 are non-ASCII (emoji and non-English reviews). Comments need HTML-stripping and Unicode-aware handling before any text analysis.

**`comments` has zero null values — beware your CSV reader.** An earlier pass here reported 8 null comments. That was wrong: `pandas.read_csv` applies a global `na_values` list that coerces the literal strings `N/A`, `n/a` and `NA` to `NaN`, and exactly 8 guests typed one of those as their entire review (real reviewer names, real dates, real listings). Read this file with `polars` — or with `pandas(keep_default_na=False)` — or you will silently destroy eight real reviews.

**`neighbourhoods.csv` has a trailing blank row.** The file ends with a bare `,\n`, producing a 16th all-null record. `neighbourhoods.geojson` has the matching defect: **17 features, of which 2 have `null` geometry and `null` properties**. Both must be dropped, or a spatial join will throw on the null geometry and a lookup join will gain a phantom category.

**`price` and its dependents are missing for 32 listings** (6.5%). This decomposes cleanly: 22 listings returned no quote at all; 5 returned `is_available: false`; 5 returned `is_available: null` — and those last 5 are exactly the 5 listings where `has_availability` is null. So `has_availability = NaN` means *the quote failed*, not *the listing is unavailable*; all 5 have `availability_365 > 0`.

**The two `listings` files disagree on `price`, `name`, and `neighbourhood`:**
- `price`: summary is the **half-up rounding to whole dollars** of the detailed value (verified 458/458). `$80.43` → `80.0`. **The summary file loses cents; use the detailed file for price.**
- `name`: the summary file preserves literal newlines inside 2 titles; the detailed file replaced them with spaces.
- `neighbourhood`: the summary file's `neighbourhood` holds the ward. The detailed file's identically-named `neighbourhood` is **100% null** — its ward lives in `neighbourhood_cleansed`. This is a live trap for anyone joining the two files.

**Extreme values that are real but need winsorising.** `price` runs to \$1,701/night (p95 = \$374); `number_of_reviews` to 996; `reviews_per_month` to 10.43; `minimum_nights` to 365. One listing (`43736299`, a stale "previous scrape" row) has null `minimum_nights` and `maximum_nights`.

### 7.3 Missing historical data

Reviews begin **2014-07-01** and end **2026-06-16** (the scrape date; no reviews post-date it, as expected). Two structural breaks:

- **2020 shows a COVID trough** (1,235 reviews, down from 1,728 in 2019). Any year-over-year model spanning 2020 must handle it.
- **2026 is a partial year** — 2,742 reviews through 16 June, and June itself holds only 144 (vs 686 in May). **Never compare 2026 totals to a full year**; the last month is 52% complete.

---

## 8. Assumptions made about ambiguous fields

These are decisions taken where the data does not settle the question. They should be revisited if downstream results are sensitive to them.

| # | Field | Ambiguity | Assumption adopted | Risk if wrong |
|---|---|---|---|---|
| 1 | `price` | Nightly rate, or quote-window average? | It is the quote's `price_per_night`. Listings whose quote says `"Average monthly price"` (n=47) are **excluded from nightly-price statistics** and reported separately. | Understates price in wards with long-stay stock |
| 2 | `available = f` | Booked or host-blocked? | **Cannot be resolved.** Treated as "not offered". No occupancy is inferred from the calendar. | Any calendar-derived occupancy figure would be wrong |
| 3 | `estimated_occupancy_l365d` | Observed or modelled? | Modelled (50% review rate, 70% cap). Used **only ordinally**, never as a level. The 37 listings at the 255 cap are flagged as censored. | Absolute revenue figures would be spurious |
| 4 | `source = previous scrape` | Active or delisted? | **Possibly delisted.** Retained for supply counts, excluded from price/availability analysis. Reported as a sensitivity. | Overstates active supply by up to 34 (6.9%) |
| 5 | `bedrooms` null (112, 22.9%) | Studio, or not declared? | **Not declared.** 94 of the 112 are `Private room` listings, where the room *is* the bedroom; only 10 mention "studio". Imputed as 1 for private rooms, left null otherwise — **not** imputed as 0. | Zero-imputation would fabricate 112 studios |
| 6 | `bathrooms` null (45) | Missing, or no bathroom? | Missing. Recovered by parsing `bathrooms_text` where present (`Half-bath` → 0.5). Never imputed as 0; the observed minimum is 0.5. | Would create impossible bathroom-less listings |
| 7 | `maximum_nights = 1125` | Host choice, or platform default? | Platform default sentinel ≈ "unlimited". Excluded from `maximum_nights` distributions. | Bimodal artifact at 1125 (63,746 nights) contaminates the mean |
| 8 | Ward names | Neighbourhoods, or electoral wards? | **Electoral wards.** Reported as wards; no vernacular neighbourhood names are attached to them. | Mislabels findings and misleads a non-Albany reader |
| 9 | `host_id` vs `host_profile_id` | Two hosts, or two IDs? | One host, two IDs (verified 1:1 bijection). `host_id` is canonical. | Double-counting hosts |
| 10 | `estimated_occupancy = 0` (108) | Never booked, or quiet year? | **No reviews in the last 12 months** — all 108 have `number_of_reviews_ltm = 0`, but 48 have lifetime reviews. Not treated as "never booked". | Would misclassify 48 previously-active listings |
| 11 | Zero-review listings (60) | New, or unpopular? | Indeterminate; `host_since` is null so listing age cannot be recovered. Excluded from all review-score analysis (their scores are null by construction, not by choice). | Selection bias in rating analyses |
| 12 | 15 duplicate coordinates | Geocoding collision, or one building? | One building — all 10 duplicate groups are single-host. Kept as distinct listings. | Would erroneously de-duplicate real units |

---

## 9. Cross-city schema comparison

**Only one city is present.** All 490 listings fall within Albany, NY — latitude 42.6307 – 42.7149, longitude −73.8765 – −73.7383, and all 15 `neighbourhood_cleansed` values are Albany electoral wards. There is no second city to compare against, so the requested cross-city schema diff is **not applicable to this directory as delivered**.

Should a second city be added, these are the structural differences to expect and check first, based on what this scrape reveals:

1. **`neighbourhood_group_cleansed` will be populated for some cities** (New York's boroughs, London's boroughs) and null for others (Albany). Code must not assume a two-level geography.
2. **`license` populated vs null.** Albany's is entirely null. Cities with registration regimes (New Orleans, Santa Monica) return real values in varying formats.
3. **The undocumented `price_quote_*` and `hosts_time_as_*` columns may not appear at all** in scrapes from other dates — they are not in the official dictionary, so their presence is version-dependent, not city-dependent. Compare `scrape_id` before comparing schemas.
4. **Currency.** `price_quote_raw.currency` is `USD` throughout here. Non-US cities carry local currency and `price` is *not* converted, so cross-city price comparison requires an FX step and a stated conversion date.
5. **Calendar window offsets** differ per city because each city is crawled on its own date; align on day-offset, not on calendar date.
6. **The `source` vocabulary** (`city scrape` here, `neighbourhood search` in the dictionary) may vary by scrape vintage.

---

## 10. Recommended handling before analysis

```python
import pandas as pd, numpy as np, json

BASE = r"C:\Users\USER\Desktop\Talent Assessment Program"

# NOTE: filenames are swapped relative to their contents.
listings = pd.read_csv(f"{BASE}/listings.csv", low_memory=False)          # 90-col DETAILED
summary  = pd.read_csv(f"{BASE}/listings(detailed).csv")                  # 19-col SUMMARY
calendar = pd.read_csv(f"{BASE}/calendar.csv", parse_dates=["date"])
reviews  = pd.read_csv(f"{BASE}/reviews.csv", parse_dates=["date"])
wards    = pd.read_csv(f"{BASE}/neighbourhoods.csv").dropna(subset=["neighbourhood"])

# price: strip $ and thousands separators; keep cents (the summary file rounds them away)
listings["price_num"] = pd.to_numeric(
    listings["price"].str.replace(r"[$,]", "", regex=True), errors="coerce")

# flag the 47 listings priced from an average-monthly quote — NOT a nightly rate
def is_monthly(raw):
    if not isinstance(raw, str): return False
    items = json.loads(raw)["quote"].get("raw_price_line_items") or []
    return any(i.get("description") == "Average monthly price" for i in items)
listings["price_is_monthly_avg"] = listings["price_quote_raw"].map(is_monthly)

# ward key lives in neighbourhood_cleansed, NOT in `neighbourhood` (100% null)
listings["ward"] = listings["neighbourhood_cleansed"]

# align calendar windows before any GROUP BY date
cal = calendar[(calendar.date >= "2026-06-22") & (calendar.date <= "2027-06-15")]

# occupancy censoring and staleness flags
listings["occ_at_cap"] = listings["estimated_occupancy_l365d"] >= 255
listings["possibly_delisted"] = listings["source"] == "previous scrape"

# drop the null-geometry features when loading the GeoJSON
gj = json.load(open(f"{BASE}/neighbourhoods.geojson"))
gj["features"] = [f for f in gj["features"] if f["geometry"] is not None]
```

**Analysis-ready population.** For price work the filter chain is exact:

| Step | Listings remaining |
|---|---:|
| All listings | 490 |
| Drop 34 `previous scrape` (possibly delisted) | 456 |
| Drop 44 priced from an average-monthly quote | 412 |
| Drop 8 with no price quote returned | **404** |

**404 listings (82.4% of the file) carry a comparable nightly rate.** State this denominator explicitly wherever a price figure is reported. Availability and review analyses can use larger populations — 456 and 430 respectively — because they do not depend on `price`.
