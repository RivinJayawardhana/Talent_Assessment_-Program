-- Analytical use cases against the star schema.
--   duckdb -readonly lake/ia.duckdb < sql/analytics.sql
--
-- Every query goes through the mart views, never the raw facts. The marts encode
-- the traps: mixed currencies, average-monthly quotes, the dense calendar window.


-- 1. Average nightly price by city and room type.
--    Grouped by currency ON PURPOSE: Inside Airbnb never converts, so averaging
--    USD and EUR into one number is meaningless. [DQ-3: comparable prices only]
SELECT city_slug, currency, room_type,
       count(*)                        AS n_listings,
       round(avg(price_per_night), 2)  AS avg_nightly,
       round(median(price_per_night), 2) AS median_nightly
FROM mart.listing_master
WHERE price_per_night IS NOT NULL
GROUP BY city_slug, currency, room_type
ORDER BY city_slug, avg_nightly DESC;


-- 2. Top revenue-estimated listings. Revenue = booked canonical nights * nightly
--    rate, and is null unless the price is comparable, so this never fabricates.
SELECT city_slug, listing_id, name, occupancy_rate,
       price_per_night, revenue_estimate_canonical
FROM mart.listing_master
WHERE revenue_estimate_canonical IS NOT NULL
ORDER BY revenue_estimate_canonical DESC
LIMIT 20;


-- 3. Neighbourhood league table: density, median price, rating, occupancy.
SELECT city_slug, ward, listing_density,
       median_price_per_night, avg_rating, avg_occupancy_rate
FROM mart.neighbourhood_agg
ORDER BY city_slug, listing_density DESC;


-- 4. Price outliers, by Tukey fence, per city. The high tail is where a few
--    luxury listings drag the mean above the median.
SELECT city_slug, metric, side, count(*) AS n_outliers,
       min(value) AS min_val, max(value) AS max_val
FROM mart.outlier
GROUP BY city_slug, metric, side
ORDER BY city_slug, metric, side;


-- 5. Host tenure vs. rating: do longer-tenured hosts score better?
SELECT CASE WHEN host_tenure_years < 2 THEN '0-2y'
            WHEN host_tenure_years < 5 THEN '2-5y'
            WHEN host_tenure_years < 10 THEN '5-10y'
            ELSE '10y+' END           AS tenure_band,
       count(*)                        AS n_listings,
       round(avg(review_scores_rating), 3) AS avg_rating,
       round(avg(review_frequency_per_month), 2) AS avg_reviews_per_month
FROM mart.listing_master
WHERE host_tenure_years IS NOT NULL
GROUP BY tenure_band
ORDER BY tenure_band;


-- 6. Price per bedroom, the size-adjusted comparison. Guarded against 0 bedrooms
--    (studios) in the view, so the null here is "studio", not "divide by zero".
SELECT city_slug, room_type,
       round(avg(price_per_bedroom), 2) AS avg_price_per_bedroom
FROM mart.listing_master
WHERE price_per_bedroom IS NOT NULL
GROUP BY city_slug, room_type
ORDER BY city_slug, avg_price_per_bedroom DESC;


-- 7. Host market concentration: who controls the most inventory per city?
SELECT city_slug, host_name, listings_in_scrape
FROM mart.host_concentration
ORDER BY listings_in_scrape DESC
LIMIT 20;


-- 8. Cross-city comparison, currency-aware. One schema, every configured city.
SELECT city_slug, currency,
       count(*)                          AS listings,
       round(avg(occupancy_rate), 3)     AS avg_occupancy,
       round(median(price_per_night), 2) AS median_nightly
FROM mart.listing_master
GROUP BY city_slug, currency
ORDER BY listings DESC;
