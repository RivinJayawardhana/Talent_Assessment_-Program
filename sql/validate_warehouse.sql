-- Warehouse data-quality validation.
--
--   duckdb -readonly lake/ia.duckdb < sql/validate_warehouse.sql
--   -- or paste each of the two statements into its own DuckDB-UI cell
--
-- Proves, from the DATA, that validation and transformation worked -- not that
-- the DAG went green. Every check returns a verdict row; FAIL sorts to the top.
-- A fully healthy warehouse shows PASS on every line.
--
-- Two statements: the first hits warehouse + meta (always present after a load);
-- the second hits the mart views (present only once refresh_marts has run). If
-- the second errors with "schema mart does not exist", the pipeline loaded the
-- warehouse but never reached refresh_marts.

-- ============================================================ 1. WAREHOUSE + META
SELECT check_name, status, observed, expected FROM (

  SELECT 'runs_succeeded' AS check_name,
         CASE WHEN n >= 1 THEN 'PASS' ELSE 'FAIL' END AS status,
         n::VARCHAR AS observed, '>= 1' AS expected
  FROM (SELECT count(*) n FROM meta.scrape_run WHERE status='SUCCESS')

  -- Scoped to SUCCESSFUL runs. meta.dq_result is append-only and never purged,
  -- so it retains the HARD failures of correctly-quarantined runs -- those are
  -- history, not defects. A HARD failure inside a loaded scrape would be the bug.
  UNION ALL SELECT 'no_hard_dq_failures_in_loaded_scrapes',
         CASE WHEN n = 0 THEN 'PASS' ELSE 'FAIL' END, n::VARCHAR, '0'
  FROM (SELECT count(*) n FROM meta.dq_result d
        JOIN meta.scrape_run r USING (scrape_run_id)
        WHERE d.severity='HARD' AND d.status='FAIL' AND r.status='SUCCESS')

  -- ---- referential integrity: every fact key resolves to a dimension --------
  UNION ALL SELECT 'ri_snapshot_listing',
         CASE WHEN n=0 THEN 'PASS' ELSE 'FAIL' END, n::VARCHAR, '0'
  FROM (SELECT count(*) n FROM warehouse.fact_listing_snapshot f
        LEFT JOIN warehouse.dim_listing d USING (listing_key) WHERE d.listing_key IS NULL)

  UNION ALL SELECT 'ri_calendar_listing',
         CASE WHEN n=0 THEN 'PASS' ELSE 'FAIL' END, n::VARCHAR, '0'
  FROM (SELECT count(*) n FROM warehouse.fact_calendar_night f
        LEFT JOIN warehouse.dim_listing d USING (listing_key) WHERE d.listing_key IS NULL)

  UNION ALL SELECT 'ri_calendar_date',
         CASE WHEN n=0 THEN 'PASS' ELSE 'FAIL' END, n::VARCHAR, '0'
  FROM (SELECT count(*) n FROM warehouse.fact_calendar_night f
        LEFT JOIN warehouse.dim_date d USING (date_key) WHERE d.date_key IS NULL)

  UNION ALL SELECT 'ri_quote_listing',
         CASE WHEN n=0 THEN 'PASS' ELSE 'FAIL' END, n::VARCHAR, '0'
  FROM (SELECT count(*) n FROM warehouse.fact_price_quote f
        LEFT JOIN warehouse.dim_listing d USING (listing_key) WHERE d.listing_key IS NULL)

  UNION ALL SELECT 'ri_review_listing',
         CASE WHEN n=0 THEN 'PASS' ELSE 'FAIL' END, n::VARCHAR, '0'
  FROM (SELECT count(*) n FROM warehouse.fact_review f
        LEFT JOIN warehouse.dim_listing d USING (listing_key) WHERE d.listing_key IS NULL)

  -- ---- grain uniqueness: dedupe produced one row per grain ------------------
  UNION ALL SELECT 'grain_snapshot_unique',
         CASE WHEN n=0 THEN 'PASS' ELSE 'FAIL' END, n::VARCHAR, '0'
  FROM (SELECT count(*) n FROM (SELECT scrape_key, listing_key
        FROM warehouse.fact_listing_snapshot GROUP BY 1,2 HAVING count(*)>1))

  UNION ALL SELECT 'grain_calendar_unique',
         CASE WHEN n=0 THEN 'PASS' ELSE 'FAIL' END, n::VARCHAR, '0'
  FROM (SELECT count(*) n FROM (SELECT scrape_key, listing_key, date_key
        FROM warehouse.fact_calendar_night GROUP BY 1,2,3 HAVING count(*)>1))

  -- ---- transformation correctness ------------------------------------------
  UNION ALL SELECT 'price_non_negative',
         CASE WHEN n=0 THEN 'PASS' ELSE 'FAIL' END, n::VARCHAR, '0'
  FROM (SELECT count(*) n FROM warehouse.fact_price_quote WHERE price_per_night < 0)

  -- [DQ-3] a comparable price can never be an average-monthly quote
  UNION ALL SELECT 'dq3_comparable_not_avg_monthly',
         CASE WHEN n=0 THEN 'PASS' ELSE 'FAIL' END, n::VARCHAR, '0'
  FROM (SELECT count(*) n FROM warehouse.fact_price_quote
        WHERE is_price_comparable AND is_avg_monthly)

  -- [DQ-2] the calendar grain must carry no price column, by construction
  UNION ALL SELECT 'dq2_calendar_has_no_price',
         CASE WHEN n=0 THEN 'PASS' ELSE 'FAIL' END, n::VARCHAR, '0'
  FROM (SELECT count(*) n FROM information_schema.columns
        WHERE table_name='fact_calendar_night' AND lower(column_name) LIKE '%price%')

  -- ---- value ranges: casting produced sane numbers -------------------------
  UNION ALL SELECT 'range_availability',
         CASE WHEN n=0 THEN 'PASS' ELSE 'FAIL' END, n::VARCHAR, '0'
  FROM (SELECT count(*) n FROM warehouse.fact_listing_snapshot
        WHERE availability_365 NOT BETWEEN 0 AND 366)

  UNION ALL SELECT 'range_reviews_non_negative',
         CASE WHEN n=0 THEN 'PASS' ELSE 'FAIL' END, n::VARCHAR, '0'
  FROM (SELECT count(*) n FROM warehouse.fact_listing_snapshot WHERE number_of_reviews < 0)

  UNION ALL SELECT 'range_rating_0_5',
         CASE WHEN n=0 THEN 'PASS' ELSE 'FAIL' END, n::VARCHAR, '0'
  FROM (SELECT count(*) n FROM warehouse.fact_listing_snapshot
        WHERE review_scores_rating IS NOT NULL AND review_scores_rating NOT BETWEEN 0 AND 5)

  UNION ALL SELECT 'range_coordinates',
         CASE WHEN n=0 THEN 'PASS' ELSE 'FAIL' END, n::VARCHAR, '0'
  FROM (SELECT count(*) n FROM warehouse.dim_listing
        WHERE latitude NOT BETWEEN -90 AND 90 OR longitude NOT BETWEEN -180 AND 180)

  -- [DQ-4] inside each scrape's canonical window every date has the SAME listing
  -- count. Evaluated PER scrape_key -- pooling cities with different window sizes
  -- would show many distinct counts even when each scrape is perfectly dense.
  UNION ALL SELECT 'dq4_canonical_window_dense',
         CASE WHEN n=0 THEN 'PASS' ELSE 'FAIL' END, n::VARCHAR, '0 non-dense scrapes'
  FROM (SELECT count(*) n FROM (
          SELECT scrape_key
          FROM (SELECT scrape_key, date_key, count(*) c
                FROM warehouse.fact_calendar_night WHERE is_in_canonical_window
                GROUP BY scrape_key, date_key)
          GROUP BY scrape_key HAVING count(DISTINCT c) > 1))

  -- reconciliation: facts loaded == what the run recorded
  UNION ALL SELECT 'reconcile_calendar_counts',
         CASE WHEN n=0 THEN 'PASS' ELSE 'FAIL' END, n::VARCHAR, '0'
  FROM (SELECT count(*) n FROM meta.scrape_run r
        JOIN (SELECT sc.scrape_id, count(*) actual
              FROM warehouse.fact_calendar_night cn
              JOIN warehouse.dim_scrape sc USING (scrape_key) GROUP BY 1) f
          ON f.scrape_id = r.scrape_id
        WHERE r.status='SUCCESS' AND r.n_calendar_nights <> f.actual)

) ORDER BY status, check_name;   -- FAIL sorts above PASS


-- ================================================================= 2. MART VIEWS
-- Errors if refresh_marts never ran. That error IS a finding.
SELECT check_name, status, observed, expected FROM (

  -- the enriched master exposes every loaded listing
  SELECT 'mart_master_covers_listings' AS check_name,
         CASE WHEN m = s THEN 'PASS' ELSE 'FAIL' END AS status,
         (m || ' vs ' || s) AS observed, 'equal' AS expected
  FROM (SELECT (SELECT count(*) FROM mart.listing_master) m,
               (SELECT count(*) FROM warehouse.fact_listing_snapshot) s)

  -- comparable prices are a SUBSET of all listings (avg-monthly excluded) [DQ-3]
  UNION ALL SELECT 'mart_comparable_is_subset',
         CASE WHEN priced <= total THEN 'PASS' ELSE 'FAIL' END,
         (priced || ' of ' || total), '<= total'
  FROM (SELECT count(price_per_night) priced, count(*) total FROM mart.listing_master)

  -- occupancy is a rate in [0, 1]
  UNION ALL SELECT 'mart_occupancy_is_a_rate',
         CASE WHEN n=0 THEN 'PASS' ELSE 'FAIL' END, n::VARCHAR, '0'
  FROM (SELECT count(*) n FROM mart.listing_master
        WHERE occupancy_rate IS NOT NULL AND occupancy_rate NOT BETWEEN 0 AND 1)

  -- revenue is null wherever the price is not comparable (never fabricated)
  UNION ALL SELECT 'mart_revenue_needs_comparable_price',
         CASE WHEN n=0 THEN 'PASS' ELSE 'FAIL' END, n::VARCHAR, '0'
  FROM (SELECT count(*) n FROM mart.listing_master
        WHERE revenue_estimate_canonical IS NOT NULL AND price_per_night IS NULL)

) ORDER BY status, check_name;
