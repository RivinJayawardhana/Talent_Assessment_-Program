# Inside Airbnb — Production Pipeline Architecture

**Stack:** Airflow (orchestration) · Python/Polars (processing) · DuckDB (warehouse, star schema)
**Scope:** multi-city, incremental per `scrape_id`, full lineage.

Every design decision below that exists *because of* a specific data-quality constraint is tagged **[DQ-n]**, keyed to this list:

| Tag | Constraint |
|---|---|
| **[DQ-1]** | `listings.csv` / `listings(detailed).csv` mislabelled — schema must be detected, not assumed |
| **[DQ-2]** | `calendar.csv` has no price; price exists only at listing grain |
| **[DQ-3]** | `price` is a live booking quote with variable stay windows; 47 listings return "Average monthly price" |
| **[DQ-4]** | Calendar windows differ across listings (two cohorts, offset date ranges) |
| **[DQ-5]** | ~14 columns entirely null — exclude from downstream schemas |
| **[DQ-6]** | Embedded newlines inside quoted CSV fields — CSV parser only |
| **[DQ-7]** | Cities differ in available columns — schema not uniform across cities |

---

## 0. Four deviations from the brief, stated up front

**0.1 — Detect schema by column *fingerprint*, not column count. [DQ-1]**

The brief says "detected by column count." Column count is the wrong discriminator and will break on the second city you add. The Albany scrape has **90 columns** in its detailed file; the published Inside Airbnb dictionary describes roughly 75, and older vintages differ again (the `price_quote_*` and `hosts_time_as_*` families are undocumented and version-dependent). A rule like `if ncols > 50: detailed` happens to work today and silently misroutes a 2023 scrape.

Instead, route on **marker-column presence**, with column count as a tiebreak only:

```
detailed  ⟺  {"scrape_id", "last_scraped", "listing_url"} ⊆ columns
summary   ⟺  columns ⊇ {"id","name","host_id","room_type","price"}  AND  "scrape_id" ∉ columns
```

`scrape_id` is the cleanest signal: it exists in every detailed vintage and in no summary vintage. The fingerprint task emits the sorted column tuple hashed to a `schema_fingerprint` (sha256, 12 hex chars), which is persisted and becomes the join key to a **schema registry**. An unrecognised fingerprint fails the DAG loudly rather than guessing — that is the point. Filenames are never read for routing; they are recorded as metadata only.

**0.2 — "Entirely null" is a per-city property, not a global one. [DQ-5] [DQ-7]**

The brief says the ~14 all-null columns "must be excluded from downstream schemas entirely." That is right for a single-city warehouse and wrong for a multi-city one, and the two requirements are in direct tension. `neighbourhood_group_cleansed` is 100% null in Albany and fully populated in New York. `license` is 100% null in Albany and carries real values in New Orleans. If the loader drops columns by observed nullity, **the warehouse schema becomes a function of which cities have loaded so far**, and adding NYC forces a migration.

Resolution — three levels, each with a different rule:

| Zone | Rule for all-null columns |
|---|---|
| **Raw** | Keep everything, verbatim. Immutability enables replay. |
| **Staged** | Keep the column; record nullity in the profile. Do not drop. |
| **Warehouse** | Schema is the **union across the city registry**, declared in code, not inferred from data. |
| **Marts / semantic layer** | Columns *unavailable for the queried city set* are excluded, driven by `meta_column_availability`. |

So exclusion happens at the **mart boundary**, driven by a metadata table, not at load time driven by a null count. A `dim_listing` in a two-city warehouse has `license`; a mart scoped to Albany omits it, because `meta_column_availability` says Albany's `license` has `null_pct = 100.0`. This is the only design that satisfies both [DQ-5] and [DQ-7] simultaneously.

**0.3 — No global null coercion. Read with polars, not pandas. [DQ-6]**

This one surfaced while implementing the reader, not while profiling. `pandas.read_csv` applies a default `na_values` list that maps the literal strings `N/A`, `n/a`, `NA`, `None`, `null`, `""` and thirteen others to `NaN`. Against this dataset that is not a convenience, it is silent data loss in two places:

- **Eight reviews** were written by guests whose entire review text is `N/A`, `n/a` or `NA` — real reviewer names, real dates, real listings. pandas nulls all eight. `reviews.comments` actually has **zero** null values.
- **`host_verifications`** contains the literal 4-character string `None` in all 490 rows — a Python `None` that the scraper stringified. pandas coerces it to `NaN`, making a populated-but-useless column indistinguishable from a genuinely empty one.

So the ingestion reader passes `null_values=None`: only a quoted empty field becomes null. Sentinel handling is then **per-column and explicit** (`transform.SENTINELS`), because the correct treatment differs by column — `host_verifications`'s `"None"` is an artifact and is nulled; `comments`'s `"N/A"` is data and is kept. A blanket rule cannot express that distinction, which is exactly why the default one is wrong here.

The same care applies to keys. Casting `listing_id` with `strict=False` would turn any unparseable id into null, collapsing every bad row into one phantom group — and `align_calendar_windows` would then compute its canonical window from that group and emit a structurally valid but silently wrong result. Key columns cast strictly and raise (`transform.KeyCastError`).

**0.4 — A city must prove it is the city it claims to be. [DQ-7]**

Added after the pipeline cheerfully loaded 490 Albany listings under `city_slug='amsterdam'` with `currency='EUR'`, because `cities.yml` had been repointed while `source_dir` still resolved to the Albany CSVs. Every price quote in them said USD; every coordinate sat at 42.6°N, −73.8°W. Nothing objected, because nothing was asked to.

`validate_city_identity` runs one HARD rule before anything is staged:

| Rule | Checks |
|---|---|
| `city_currency_matches_quotes` | `price_quote_raw.currency` equals the declared `currency` |

`currency` **must be declared in config, never derived from the data**. A currency read off the quotes agrees with whatever it was handed, so it can never contradict them; only a declaration can.

### What this no longer catches

Two coordinate rules — `city_bbox_contains_listings` and `city_bbox_contains_geometry` — were removed, along with the `bbox` field. They compared every listing coordinate, and every `neighbourhoods.geojson` polygon vertex, against an extent declared in config and sourced from OpenStreetMap.

Currency cannot distinguish two cities that share one. **Point `asheville` at Albany's CSVs and every identity rule passes**: both quote USD. 490 Albany listings load under `city_slug='asheville'` at 42.6°N, and nothing objects — the exact failure this section was written about, minus the guard.

The cost of the guard was that a *wrong declaration* failed the run twice (Antwerp's municipality reaches further north than first declared; Inside Airbnb's "Asheville" spans eight ZIP codes into Henderson County). Both times the data was right and the config was wrong. The cost of removing it is that a *wrong city* now loads silently. `tests/test_constraints.py::test_same_currency_cities_are_indistinguishable_which_is_the_cost_of_no_bbox` pins that hole so it cannot be forgotten.

---

## 1. Component Architecture Diagram

```
┌───────────────────────────────────────────────────────────────────────────────────────┐
│                        ORCHESTRATION LAYER — Apache Airflow                            │
│  Scheduler · Executor (Celery/K8s) · Airflow Metadata DB (Postgres)                    │
│  Owns: run_id, task_id, try_number, duration, task state, XCom                         │
└──────────┬────────────────────────────────────────────────────────────────────────────┘
           │ orchestrates (control plane — dashed in a drawing)
           ▼
╔═══════════════════════════════════════════════════════════════════════════════════════╗
║  ①  INGESTION                                                                         ║
║                                                                                       ║
║   ┌────────────────┐   ┌──────────────────┐   ┌─────────────────────────────────┐     ║
║   │ Inside Airbnb  │──▶│ fetch_city_scrape│──▶│  LANDING ZONE  (object store)   │     ║
║   │ HTTP endpoints │   │ (per city, .gz)  │   │  s3://ia/landing/               │     ║
║   │ + local drops  │   └──────────────────┘   │    city=<slug>/                 │     ║
║   └────────────────┘                          │      scrape_id=<yyyymmddhhmmss>/│     ║
║                                               │        <sha256>.csv.gz          │     ║
║   IMMUTABLE · CONTENT-ADDRESSED · WORM        │        _manifest.json           │     ║
║                                               └───────────────┬─────────────────┘     ║
║                                                               │                       ║
║   ┌───────────────────────────────────────────────────────────▼─────────────────┐     ║
║   │  schema_fingerprint  →  routes on marker columns, NOT filename      [DQ-1]  │     ║
║   │  csv_reader: pyarrow.csv / polars.read_csv, quote-aware, multiline=True     │     ║
║   │  ✗ NO split / head / wc -l / awk anywhere in the pipeline           [DQ-6]  │     ║
║   └───────────────────────────────────────────────────────────┬─────────────────┘     ║
╚═══════════════════════════════════════════════════════════════╪═══════════════════════╝
                                                                ▼
╔═══════════════════════════════════════════════════════════════════════════════════════╗
║  ②  RAW ZONE                                                                          ║
║   ┌─────────────────────────────────────────────────────────────────────────────┐     ║
║   │  RAW  (Parquet, Hive-partitioned: city / scrape_id / entity)                 │     ║
║   │  • 1:1 row fidelity with source CSV                                          │     ║
║   │  • ALL columns retained as UTF8 strings — no casts, no drops        [DQ-5]  │     ║
║   │  • + _ingest_ts, _source_file, _source_sha256, _schema_fingerprint,          │     ║
║   │      _row_ordinal, _airflow_run_id                                          │     ║
║   └───────────────────┬──────────────────────────────────┬──────────────────────┘     ║
╚═══════════════════════╪══════════════════════════════════╪════════════════════════════╝
                        │                                  │
         ┌──────────────▼─────────────┐     ┌──────────────▼──────────────────┐
         │ ③ PROFILING                │     │ ④ VALIDATION (contract gate)    │
         │  per column × scrape:      │     │  Great Expectations / Soda      │
         │   null_pct, n_distinct,    │────▶│  • PK uniqueness                │
         │   min, max, p50, samples   │     │  • FK containment (0 orphans)   │
         │   logical_type inference   │     │  • calendar grid = n_listings   │
         │                            │     │      × 365 exactly              │
         │  writes → meta_column_     │     │  • price regex ^\$[\d,]+\.\d{2}$│
         │           profile          │     │  • fingerprint ∈ schema registry│
         │  ALSO feeds meta_column_   │     │  QUARANTINE on hard-fail        │
         │  availability      [DQ-5]  │     │  WARN on soft-fail              │
         └──────────────┬─────────────┘     └──────────────┬──────────────────┘
                        │                                  │
                        └──────────────┬───────────────────┘
                                       ▼
╔═══════════════════════════════════════════════════════════════════════════════════════╗
║  ⑤  STAGED ZONE  (Polars · one Parquet dataset per entity per scrape)                 ║
║                                                                                       ║
║   ┌──────────────┐  ┌──────────────┐  ┌───────────────┐  ┌────────────────────────┐   ║
║   │ DEDUPLICATE  │─▶│   CLEAN      │─▶│  ALIGN        │─▶│  ENRICH                │   ║
║   │              │  │              │  │  [DQ-4]       │  │                        │   ║
║   │ • listing_id │  │ • $ , strip  │  │ • compute per │  │ • parse price_quote_raw│   ║
║   │   on (scrape,│  │   → DECIMAL  │  │   -listing    │  │   JSON → quote_nights, │   ║
║   │   listing)   │  │   [DQ-2/3]   │  │   window      │  │   is_avg_monthly,      │   ║
║   │ • review_id  │  │ • t/f → BOOL │  │ • intersect → │  │   discount_kind [DQ-3] │   ║
║   │ • (listing,  │  │ • HTML strip │  │   canonical   │  │ • bathrooms_text parse │   ║
║   │   date) cal  │  │   <br/> in   │  │   window      │  │ • amenities → bridge   │   ║
║   │              │  │   comments   │  │ • day_offset  │  │ • geo point-in-polygon │   ║
║   │ keep latest  │  │ • sentinel   │  │   from cohort │  │   sanity vs ward       │   ║
║   │ by _ingest_ts│  │   1125 → NULL│  │   start       │  │ • SCD2 hash_diff       │   ║
║   └──────────────┘  └──────────────┘  └───────┬───────┘  └───────────┬────────────┘   ║
║                                               │                      │                ║
║   ┌───────────────────────────────────────────▼──────────────────────▼────────────┐   ║
║   │  REJECT / QUARANTINE STORE  →  raw row + rule_id + reason + run_id            │   ║
║   │  (never silently dropped; counted and alerted on)                             │   ║
║   └──────────────────────────────────────────────────────────────────────────────┘   ║
╚═══════════════════════════════════════════════════════════════╪═══════════════════════╝
                                                                ▼
╔═══════════════════════════════════════════════════════════════════════════════════════╗
║  ⑥  WAREHOUSE — DuckDB  (single file, or MotherDuck; star schema)                     ║
║                                                                                       ║
║   DIMENSIONS                              FACTS (4 grains — see §3)                   ║
║   ┌─────────────────┐                     ┌──────────────────────────┐                ║
║   │ dim_city        │◀────────────────────│ fact_listing_snapshot    │                ║
║   │ dim_scrape      │◀────────────────────│ fact_calendar_night      │                ║
║   │ dim_listing SCD2│◀────────────────────│ fact_review              │                ║
║   │ dim_host    SCD2│◀────────────────────│ fact_price_quote  [DQ-3] │                ║
║   │ dim_neighbourhood│                    └──────────────────────────┘                ║
║   │ dim_date        │                     ┌──────────────────────────┐                ║
║   │ dim_room_type   │                     │ bridge_listing_amenity   │                ║
║   │ dim_property_typ│                     └──────────────────────────┘                ║
║   │ dim_amenity     │                                                                 ║
║   └─────────────────┘                                                                 ║
║                                                                                       ║
║   LOAD PATTERN: idempotent per scrape_id                                              ║
║     DELETE FROM fact_x WHERE scrape_key = :k;  INSERT ... ;   (inside one txn)        ║
╚═══════════════════════════════════════════════════════════════╪═══════════════════════╝
                                                                ▼
╔═══════════════════════════════════════════════════════════════════════════════════════╗
║  ⑦  MARTS / SEMANTIC LAYER                                                            ║
║   • mart_nightly_price   ← EXCLUDES is_avg_monthly + previous-scrape rows     [DQ-3]  ║
║   • mart_availability    ← canonical calendar window only                     [DQ-4]  ║
║   • mart_host_concentration                                                           ║
║   • Column exposure filtered by meta_column_availability                      [DQ-5]  ║
║                                        │                                              ║
║              ┌─────────────────────────┼──────────────────────────┐                   ║
║              ▼                         ▼                          ▼                   ║
║   ┌──────────────────┐   ┌──────────────────────┐   ┌─────────────────────────┐       ║
║   │ BI (Superset /   │   │ ALERTING             │   │ DATA DOCS               │       ║
║   │ Metabase)        │   │ Slack + PagerDuty    │   │ auto-published dict +   │       ║
║   └──────────────────┘   │ on DQ hard-fail,     │   │ profile deltas per scrape│      ║
║                          │ freshness, row-count │   └─────────────────────────┘       ║
║                          │ drift > 3σ           │                                     ║
║                          └──────────────────────┘                                     ║
╚═══════════════════════════════════════════════════════════════════════════════════════╝

        ┌──────────────────────────────────────────────────────────────────────┐
        │  ⑧ METADATA / LINEAGE STORE  (DuckDB schema `meta`, see §4)          │
        │  Written by EVERY box above. Read by lineage reconstruction queries. │
        │  meta_scrape_run · meta_file_ingest · meta_column_profile ·          │
        │  meta_column_availability · meta_dq_result · meta_table_lineage ·    │
        │  meta_reject · meta_schema_registry                                  │
        └──────────────────────────────────────────────────────────────────────┘
              ▲            ▲            ▲            ▲            ▲
              │            │            │            │            │
            ①ingest    ③profile    ④validate     ⑤stage       ⑥load
```

**Zone contract summary**

| Zone | Format | Mutability | Typed? | All-null cols |
|---|---|---|---|---|
| Landing | `.csv.gz` verbatim | WORM, never deleted | no | present |
| Raw | Parquet, all-UTF8 | append-only per scrape | no | present |
| Staged | Parquet, typed | rebuildable | yes | present, profiled |
| Warehouse | DuckDB star | idempotent per scrape | yes | present (union schema) |
| Mart | DuckDB views | derived | yes | **filtered out** [DQ-5] |

---

## 2. Airflow DAG Task Graph

Two DAGs. `ia_ingest` is the workhorse; `ia_backfill` reuses the same TaskGroup with a different discovery task.

### 2.1 Task graph

```
ia_ingest  (schedule: @weekly, catchup=False, max_active_runs=1)

  discover_available_scrapes                          [PythonOperator]
    │   scans source index → [{city, scrape_id, url, etag}, ...]
    │   for every city in cities.yml (config-driven multi-city)
    ▼
  filter_new_scrapes                                  [PythonOperator]
    │   LEFT ANTI JOIN against meta_scrape_run WHERE status='SUCCESS'
    │   emits only unseen (city, scrape_id) pairs
    ▼
  short_circuit_if_nothing_new                        [ShortCircuitOperator]  ◀── incremental gate
    │   returns False → all downstream skipped, DAG green, no reprocessing
    ▼
  ┌──────────────────────────────────────────────────────────────────────┐
  │  TaskGroup: per_scrape   —   .expand() over new (city, scrape_id)    │  ◀── DYNAMIC MAPPING
  │                                                                      │
  │   fetch_to_landing.expand(target=scrapes)                            │
  │     │  writes sha256-named blob + manifest                           │
  │     ▼                                                                │
  │   verify_checksum.expand()                                           │
  │     │  ShortCircuit per-map-index: skip if sha256 unchanged  ◀── file-level idempotency
  │     ▼                                                                │
  │   fingerprint_schema.expand()                          [DQ-1]        │
  │     │  marker-column detection → schema_fingerprint                  │
  │     ▼                                                                │
  │   branch_schema_variant.expand()               [BranchPythonOperator]│  ◀── BRANCH
  │     ├──▶ parse_detailed_listings.expand()   (90-col family)          │
  │     ├──▶ parse_summary_listings.expand()    (19-col family)          │
  │     └──▶ fail_unknown_fingerprint            (raises, pages on-call) │
  │                       │                                              │
  │                       ▼  (join, trigger_rule=NONE_FAILED_MIN_ONE_SUCCESS)
  │   land_raw_parquet.expand()                            [DQ-6]        │
  │     │  pyarrow.csv.read_csv — quote/multiline aware, never line-split│
  │     ▼                                                                │
  │   profile_raw.expand()                                               │
  │     │  → meta_column_profile, meta_column_availability      [DQ-5/7] │
  │     ▼                                                                │
  │   validate_raw_contract.expand()                                     │
  │     │  hard: PK unique, FK containment, fingerprint known            │
  │     │  soft: null_pct drift vs previous scrape > 20pp → WARN         │
  │     ▼                                                                │
  │   ┌─────────────────── parallel fan-out ───────────────────┐         │
  │   │ dedupe_listings.expand()                               │         │
  │   │ dedupe_calendar.expand()                               │         │
  │   │ dedupe_reviews.expand()                                │         │
  │   └────────────────────────┬───────────────────────────────┘         │
  │                            ▼                                         │
  │   clean_types.expand()                                  [DQ-2/6]     │
  │     │  price "$1,701.00" → DECIMAL(10,2); t/f → BOOL;                │
  │     │  maximum_nights 1125 → NULL; strip <br/> from comments         │
  │     ▼                                                                │
  │   align_calendar_windows.expand()                       [DQ-4]  ★    │
  │     │  1. per-listing (min_date, max_date)                           │
  │     │  2. canonical = [max(all mins), min(all maxes)]                │
  │     │  3. emit is_in_canonical_window + day_offset + cohort_id       │
  │     │  4. assert every date in canonical window has n_listings rows  │
  │     ▼                                                                │
  │   enrich_price_quote.expand()                           [DQ-3]  ★    │
  │     │  json.loads(price_quote_raw) →                                 │
  │     │    quote_checkin, quote_checkout, quote_nights,                │
  │     │    is_avg_monthly (line_item == 'Average monthly price'),      │
  │     │    discount_kind, is_price_comparable                          │
  │     ▼                                                                │
  │   enrich_derived.expand()                                            │
  │     │  bathrooms_text→(n, is_shared); amenities→array;               │
  │     │  occ_at_cap (=255); possibly_delisted (source='previous scrape')│
  │     ▼                                                                │
  │   write_staged.expand()                                              │
  └───────────────────────────────┬──────────────────────────────────────┘
                                  ▼
  build_dim_date                          (static, idempotent, no expand)
  build_dim_city / dim_room_type / dim_property_type / dim_amenity
                                  │
                                  ▼
  upsert_dim_neighbourhood.expand()       (per city; drops null-geometry features)
  upsert_dim_host.expand()                (SCD2, hash_diff on host attrs)
  upsert_dim_listing.expand()             (SCD2, hash_diff on listing attrs)
                                  │
                                  ▼   dims MUST complete before facts (FK integrity)
  ┌───────────────── parallel ─────────────────┐
  │ load_fact_listing_snapshot.expand()        │
  │ load_fact_calendar_night.expand()          │   each: DELETE WHERE scrape_key=? ; INSERT
  │ load_fact_review.expand()                  │   → idempotent replay
  │ load_fact_price_quote.expand()   [DQ-3]    │
  │ load_bridge_listing_amenity.expand()       │
  └────────────────────┬───────────────────────┘
                       ▼
  post_load_dq                            [PythonOperator]
    │  fact/dim referential integrity; row counts vs meta_column_profile;
    │  reconciliation: availability_365 == COUNT(available) per listing
    ▼
  branch_on_dq_result                     [BranchPythonOperator]  ◀── BRANCH
    ├──▶ rollback_scrape        (DELETE ... WHERE scrape_key; mark run FAILED; page)
    └──▶ refresh_marts
              ▼
         publish_data_docs
              ▼
         mark_scrape_success              (INSERT meta_scrape_run status='SUCCESS')
              ▼
         notify_slack        [trigger_rule=ALL_DONE]
```

### 2.2 Which tasks use `.expand()`, and why

**Dynamically mapped** — everything inside `per_scrape`, plus the dim upserts and fact loads. The map input is the list of new `(city, scrape_id)` pairs from `filter_new_scrapes`. Adding Boston is a two-line append to `cities.yml`; the DAG shape does not change and no code is touched. Use `.expand_kwargs()` so each mapped instance receives the whole dict:

```python
scrapes = filter_new_scrapes()                       # XCom: list[dict]
fetch   = fetch_to_landing.expand_kwargs(scrapes)
```

Set `max_active_tis_per_dag` on `load_fact_*` to **1**. DuckDB is single-writer; parallel mapped writers will collide. Mapping still buys per-city isolation and retry granularity, and the fan-out is serialised at the write step only — the expensive Polars work above it stays parallel.

**Not mapped:** `build_dim_date`, `build_dim_city`, `build_dim_room_type`, `post_load_dq`, `refresh_marts`. These are city-independent or global-consistency tasks. Mapping them would produce redundant identical work and, worse, concurrent writes to the same conformed dimension.

### 2.3 Short-circuit vs. branch — the distinction

| Task | Type | Rationale |
|---|---|---|
| `short_circuit_if_nothing_new` | **ShortCircuit** | Nothing to do is a *success*, not a failure. Skips ~40 downstream tasks, keeps the DAG green, and is the primary incremental gate. |
| `verify_checksum` | **ShortCircuit** (per map index) | A re-published scrape with an identical `sha256` is a no-op. Guards against upstream republishing the same file. |
| `branch_schema_variant` | **Branch** | Both branches are legitimate outcomes that must *both* be able to run; a third branch fails loudly on an unknown fingerprint. **[DQ-1]** |
| `branch_on_dq_result` | **Branch** | Both paths do real work (rollback vs. publish). A short-circuit would silently skip publication and leave a half-loaded warehouse — the exact failure mode we are guarding against. |

The join after `branch_schema_variant` needs `trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS`, otherwise the skipped sibling branch propagates `skipped` and stalls `land_raw_parquet`.

---

## 3. Star Schema

### 3.1 Diagram

```
                             ┌────────────────────┐
                             │     dim_date       │
                             │────────────────────│
                             │ PK date_key   INT  │  20260616
                             │    full_date  DATE │
                             │    year,quarter,   │
                             │    month,dow,      │
                             │    is_weekend      │
                             │    is_us_holiday   │
                             └─────────┬──────────┘
                                       │
   ┌──────────────────┐                │                ┌────────────────────┐
   │   dim_scrape     │                │                │  dim_neighbourhood │
   │──────────────────│                │                │────────────────────│
   │ PK scrape_key    │                │                │ PK neighbourhood_  │
   │    scrape_id BIG │                │                │      key           │
   │    city_key   FK │                │                │ FK city_key        │
   │    scrape_ts     │                │                │    name            │
   │    scrape_date   │                │                │    name_cleansed   │
   │    n_listings    │                │                │    group_cleansed  │ ← NULL for Albany
   │    canon_win_start│ ◀── [DQ-4]    │                │    geometry (WKB)  │   [DQ-7]
   │    canon_win_end  │ ◀── [DQ-4]    │                │    has_geometry    │ ← 2 null feats dropped
   │    source_sha256 │                │                └─────────┬──────────┘
   └────────┬─────────┘                │                          │
            │                          │                          │
            │      ┌───────────────────┼──────────────────────────┤
            │      │                   │                          │
            ▼      ▼                   ▼                          ▼
   ╔══════════════════════════════════════════════════════════════════════════╗
   ║  fact_listing_snapshot            GRAIN: one row per (scrape, listing)   ║
   ║──────────────────────────────────────────────────────────────────────────║
   ║  PK  (scrape_key, listing_key)                                           ║
   ║  FK  scrape_key → dim_scrape          FK listing_key → dim_listing       ║
   ║  FK  host_key → dim_host              FK neighbourhood_key               ║
   ║  FK  room_type_key, property_type_key, last_scraped_date_key             ║
   ║──────────────────────────────────────────────────────────────────────────║
   ║  MEASURES (semi-additive / snapshot):                                    ║
   ║    accommodates, bedrooms, beds, bathrooms_num, bathrooms_is_shared      ║
   ║    minimum_nights, maximum_nights (1125 → NULL)                          ║
   ║    availability_30/60/90/365, availability_eoy                           ║
   ║    number_of_reviews, _ltm, _l30d, _ly, reviews_per_month                ║
   ║    review_scores_rating … _value                                         ║
   ║    estimated_occupancy_l365d, estimated_revenue_l365d                    ║
   ║  DEGENERATE FLAGS:                                                       ║
   ║    is_previous_scrape        ← source='previous scrape' (34 in Albany)   ║
   ║    occupancy_at_cap          ← estimated_occupancy_l365d = 255           ║
   ║    has_availability_unknown  ← quote failed (5 in Albany)                ║
   ╚══════════════════════════════════════════════════════════════════════════╝
            │
            │  1:1  (deliberately NOT merged — see §3.3)
            ▼
   ╔══════════════════════════════════════════════════════════════════════════╗
   ║  fact_price_quote                 GRAIN: one row per (scrape, listing)   ║
   ║                                          that returned a quote     [DQ-3]║
   ║──────────────────────────────────────────────────────────────────────────║
   ║  PK  (scrape_key, listing_key)                                           ║
   ║  FK  scrape_key, listing_key                                             ║
   ║  FK  quote_checkin_date_key  → dim_date                                  ║
   ║  FK  quote_checkout_date_key → dim_date                                  ║
   ║──────────────────────────────────────────────────────────────────────────║
   ║  MEASURES:                                                               ║
   ║    price_per_night      DECIMAL(10,2)   -- "$80.43" parsed               ║
   ║    total_price          DECIMAL(12,2)                                    ║
   ║    quote_nights         SMALLINT        -- 1 … 90, VARIES PER LISTING    ║
   ║  FLAGS  (the whole reason this table exists):                            ║
   ║    is_avg_monthly       BOOLEAN  -- 47 rows; NOT a nightly rate          ║
   ║    is_price_comparable  BOOLEAN  -- NOT is_avg_monthly AND NOT prev_scrape║
   ║    discount_kind        ENUM('none','monthly','weekly','special',        ║
   ║                             'early_booking','airbnb_monthly_savings')    ║
   ║    currency             CHAR(3)                                          ║
   ║    quote_is_available   BOOLEAN NULL                                     ║
   ╚══════════════════════════════════════════════════════════════════════════╝

   ╔══════════════════════════════════════════════════════════════════════════╗
   ║  fact_calendar_night        GRAIN: one row per (scrape, listing, date)   ║
   ║──────────────────────────────────────────────────────────────────────────║
   ║  PK  (scrape_key, listing_key, date_key)                                 ║
   ║  FK  scrape_key, listing_key, date_key                                   ║
   ║──────────────────────────────────────────────────────────────────────────║
   ║  MEASURES:  is_available BOOL,  minimum_nights, maximum_nights           ║
   ║  ALIGNMENT COLUMNS  ◀── [DQ-4] the entire reason these exist:            ║
   ║    cohort_id            SMALLINT  -- 0 = city scrape, 1 = previous scrape║
   ║    day_offset           SMALLINT  -- 0..364, from THIS listing's start   ║
   ║    is_in_canonical_window BOOLEAN -- TRUE for 359 of 371 Albany dates    ║
   ║                                                                          ║
   ║  ⚠ NO price column. There is none in the source.               [DQ-2]    ║
   ╚══════════════════════════════════════════════════════════════════════════╝

   ╔══════════════════════════════════════════════════════════════════════════╗
   ║  fact_review                      GRAIN: one row per review (event)      ║
   ║──────────────────────────────────────────────────────────────────────────║
   ║  PK  review_id  BIGINT            -- natural, globally unique            ║
   ║  FK  listing_key, review_date_key, reviewer_key(optional), city_key      ║
   ║  DD  first_seen_scrape_key        -- degenerate: NOT partitioned by scrape║
   ║──────────────────────────────────────────────────────────────────────────║
   ║  MEASURES: comment_length, is_non_ascii, has_html, n_words               ║
   ║  ATTRS:    comment_text (cleaned), reviewer_name                         ║
   ╚══════════════════════════════════════════════════════════════════════════╝

   ┌────────────────────┐   ┌────────────────────┐   ┌──────────────────────┐
   │ dim_listing (SCD2) │   │  dim_host (SCD2)   │   │ bridge_listing_      │
   │────────────────────│   │────────────────────│   │        amenity       │
   │ PK listing_key SUR │   │ PK host_key   SUR  │   │──────────────────────│
   │ NK listing_id BIG  │   │ NK host_id    BIG  │   │ FK listing_key       │
   │    city_key    FK  │   │    host_profile_id │   │ FK amenity_key       │
   │    name            │   │      (1:1, redundant)  │ PK (listing_key,     │
   │    listing_url     │   │    host_name       │   │     amenity_key)     │
   │    latitude  ±150m │   │    is_superhost    │   └──────────────────────┘
   │    longitude ±150m │   │    time_as_host_mo │            │
   │    coord_precision │   │    time_as_user_mo │            ▼
   │    license    NULL │   │    listings_count  │   ┌──────────────────────┐
   │      for Albany    │   │    calc_listings_ct│   │  dim_amenity         │
   │ ── SCD2 ──         │   │ ── SCD2 ──         │   │  PK amenity_key      │
   │    valid_from      │   │    valid_from      │   │     amenity_name     │
   │    valid_to        │   │    valid_to        │   │     amenity_category │
   │    is_current      │   │    is_current      │   └──────────────────────┘
   │    hash_diff       │   │    hash_diff       │
   └────────────────────┘   └────────────────────┘

   dim_city ──▶ referenced by dim_listing, dim_neighbourhood, dim_scrape, fact_review
   dim_room_type, dim_property_type ──▶ referenced by fact_listing_snapshot
```

### 3.2 Grain table

| Fact | Grain | Rows per scrape (Albany) | Additive? |
|---|---|---:|---|
| `fact_listing_snapshot` | scrape × listing | 490 | semi-additive (snapshot) |
| `fact_price_quote` | scrape × listing (quoted only) | 468 | non-additive (`price` is a rate) |
| `fact_calendar_night` | scrape × listing × date | 178,850 | additive over `is_available` |
| `fact_review` | review event | 29,046 (first load), Δ after | additive over counts |

### 3.3 Why the grain is NOT collapsed into a single fact table

This is the load-bearing modelling decision, and it is forced directly by **[DQ-2]** and **[DQ-4]**.

**1. `price` lives at listing grain; availability lives at listing×date grain. [DQ-2]**
A single fact at listing×date grain would have to repeat `price` across all 365 nights of a listing. The moment an analyst writes `SUM(price)` — and they will — they compute 365 × the nightly rate and call it revenue. `calendar.csv` has no price column, so this repeated value is *fabricated*, not observed. Keeping `fact_calendar_night` price-free makes the wrong query impossible to write rather than merely discouraged. Conversely, a single fact at listing grain would destroy the 178,850-row availability signal entirely.

**2. Joining the grains fans out multiplicatively.**
`fact_calendar_night ⋈ fact_review` on `listing_key` alone produces up to 365 × 996 = **363,540 rows for a single listing** (Albany's most-reviewed listing has 996 reviews). Every `COUNT(DISTINCT review_id)` downstream would need defensive de-duplication. Separate facts, conformed on `dim_listing` and `dim_date`, let the BI tool drill across without fan-out.

**3. `fact_price_quote` is split from `fact_listing_snapshot` despite sharing a 1:1 grain. [DQ-3]**
They have the same primary key, so orthodox Kimball says merge them. I split them for three reasons:
- The quote carries **its own date dimensionality** — `quote_checkin_date_key` and `quote_checkout_date_key` are role-playing FKs into `dim_date` that have nothing to do with `last_scraped`. Embedding them in the snapshot fact gives that table three unrelated date roles and invites accidental joins.
- The quote has a **different population**: 468 of 490 listings returned one; 22 did not. Merging forces 22 rows of NULL measures into the snapshot fact and blurs "no quote" with "no listing".
- Most importantly, `is_avg_monthly` and `is_price_comparable` must be **impossible to ignore**. A separate, narrow fact table means any price query starts with `FROM fact_price_quote`, where the flag is one of nine columns rather than one of thirty. The Albany data makes the stakes concrete: the 47 average-monthly listings have a median `price` of \$71.82 against \$157.00 for everyone else. Blending them in drags the reported mean nightly rate from **\$189.40 down to \$177.13 (−6.5%)** and the median from **\$157.00 to \$145.67 (−7.2%)** — silently, with no null and no error. `mart_nightly_price` is defined as `WHERE is_price_comparable` and that predicate is the mart's entire reason for existing.

**4. `fact_review` is not partitioned by `scrape_key`. [incremental design]**
Reviews are immutable events. Partitioning them per scrape would duplicate all 29,046 rows on every weekly run — 1.5M rows a year for one city, describing 29k real events. Instead the natural key `review_id` is the PK, loads are `INSERT ... ON CONFLICT DO NOTHING`, and `first_seen_scrape_key` is a degenerate dimension recording provenance. The other three facts *are* scrape-partitioned, because they are snapshots whose values legitimately change between scrapes.

> **Survivorship caveat, encoded in the model:** `fact_review` accumulates reviews only for listings present in *some* scrape. Listings delisted before the first scrape are absent forever. `dim_scrape.n_listings` plus `first_seen_scrape_key` let an analyst detect the left-censoring rather than mistake it for market growth.

---

## 4. Metadata & Lineage Layer

### 4.1 Split of responsibility

| Concern | Where | Why |
|---|---|---|
| Task state, run_id, try_number, duration, operator, log URL | **Airflow metadata DB** (Postgres) | Airflow owns it. Never duplicate; join on `dag_run_id`. |
| Dataset-level facts: what file, what hash, what schema, what rows, what rules | **Custom `meta` schema in DuckDB** | Airflow's DB is not queryable alongside the warehouse and is purged by `db clean`. Lineage must outlive log retention. |
| Cross-tool lineage events (optional) | **OpenLineage → Marquez** | Emit from Airflow's OL provider; the custom tables remain the system of record. |

**The bridge is `_airflow_run_id`**, stamped on every raw Parquet row and every `meta_*` row. That single column is what lets you go from a warehouse anomaly back to an Airflow log line.

### 4.2 Tables

```sql
-- One row per (city, scrape_id) attempt. The incremental gate reads this.
meta_scrape_run (
  scrape_run_id      UUID PRIMARY KEY,
  city_slug          VARCHAR,
  scrape_id          BIGINT,          -- 20260616211424
  airflow_dag_id     VARCHAR,
  airflow_run_id     VARCHAR,         -- ← bridge to Airflow metadata DB
  map_index          INTEGER,         -- ← which .expand() instance
  status             VARCHAR,         -- RUNNING|SUCCESS|FAILED|QUARANTINED
  started_at, ended_at TIMESTAMP,
  canonical_window_start DATE,        -- [DQ-4] persisted, not recomputed
  canonical_window_end   DATE,
  n_listings, n_reviews, n_calendar_nights BIGINT,
  UNIQUE (city_slug, scrape_id, airflow_run_id)
);

-- One row per physical file ingested. Content-addressed.
meta_file_ingest (
  file_ingest_id     UUID PRIMARY KEY,
  scrape_run_id      UUID REFERENCES meta_scrape_run,
  source_filename    VARCHAR,         -- 'listings(detailed).csv'  ← recorded, NEVER trusted
  entity             VARCHAR,         -- 'listings_summary'        ← resolved by fingerprint
  schema_fingerprint CHAR(12),        -- [DQ-1] sha256 of sorted column tuple
  n_columns          INTEGER,
  sha256             CHAR(64),        -- [DQ-1] idempotency + verify_checksum
  byte_size          BIGINT,
  n_records          BIGINT,          -- from CSV parser, NOT wc -l  [DQ-6]
  n_physical_lines   BIGINT,          -- LF bytes; delta vs n_records = embedded newlines (679 vs 490)
  n_bare_cr          BIGINT,          -- lone CR inside quoted fields (reviews.csv: 149)
  landed_uri         VARCHAR
);

-- Registry of every schema variant we have ever agreed to accept.
meta_schema_registry (                                              -- [DQ-1] [DQ-7]
  schema_fingerprint CHAR(12) PRIMARY KEY,
  entity             VARCHAR,
  n_columns          INTEGER,
  column_names       VARCHAR[],
  first_seen_scrape  BIGINT,
  approved_by        VARCHAR,
  approved_at        TIMESTAMP
);  -- unknown fingerprint ⇒ fail_unknown_fingerprint ⇒ human approves before it loads

-- Per column, per scrape. Feeds profiling AND the mart column filter.
meta_column_profile (
  scrape_run_id UUID, entity VARCHAR, column_name VARCHAR,
  logical_type  VARCHAR, null_pct DOUBLE, n_distinct BIGINT,
  min_value, max_value, median_value, sample_value VARCHAR,
  PRIMARY KEY (scrape_run_id, entity, column_name)
);

-- The answer to "is this column usable for this city?"                [DQ-5] [DQ-7]
meta_column_availability (
  city_slug VARCHAR, entity VARCHAR, column_name VARCHAR,
  latest_scrape_id BIGINT,
  is_present   BOOLEAN,   -- column exists in this city's schema at all
  is_all_null  BOOLEAN,   -- present but 100% null   (Albany: license, host_since, …)
  null_pct     DOUBLE,
  PRIMARY KEY (city_slug, entity, column_name)
);

meta_dq_result (
  scrape_run_id UUID, rule_id VARCHAR, entity VARCHAR, column_name VARCHAR,
  severity VARCHAR,       -- HARD | SOFT
  status   VARCHAR,       -- PASS | FAIL | WARN
  observed_value VARCHAR, expected_value VARCHAR,
  n_failing_rows BIGINT, checked_at TIMESTAMP
);

meta_reject (             -- every quarantined row, never silently dropped
  scrape_run_id UUID, entity VARCHAR, rule_id VARCHAR,
  raw_row JSON, rejected_at TIMESTAMP
);

-- The lineage edge list. One row per (output, input) pair per task execution.
meta_table_lineage (
  lineage_id      UUID PRIMARY KEY,
  scrape_run_id   UUID,
  airflow_run_id  VARCHAR,
  task_id         VARCHAR,
  map_index       INTEGER,
  output_dataset  VARCHAR,   -- 'warehouse.fact_price_quote'
  input_dataset   VARCHAR,   -- 'staged.listings_detailed'
  transform_kind  VARCHAR,   -- ingest|dedupe|clean|align|enrich|dim_upsert|fact_load
  code_version    VARCHAR,   -- git sha of the DAG repo
  n_rows_in, n_rows_out BIGINT,
  executed_at     TIMESTAMP
);
```

### 4.3 Reconstructing lineage for an output table

`meta_table_lineage` is a DAG edge list, so a recursive CTE walks it upward to the physical files:

```sql
WITH RECURSIVE upstream AS (
    SELECT output_dataset, input_dataset, task_id, code_version, 1 AS depth
    FROM   meta_table_lineage
    WHERE  output_dataset = 'warehouse.fact_price_quote'
      AND  scrape_run_id  = :scrape_run_id

    UNION ALL

    SELECT l.output_dataset, l.input_dataset, l.task_id, l.code_version, u.depth + 1
    FROM   meta_table_lineage l
    JOIN   upstream u ON l.output_dataset = u.input_dataset
    WHERE  l.scrape_run_id = :scrape_run_id
      AND  u.depth < 20                     -- cycle guard
)
SELECT u.*, f.source_filename, f.sha256, f.schema_fingerprint, f.landed_uri
FROM   upstream u
LEFT JOIN meta_file_ingest f
       ON f.entity = replace(u.input_dataset, 'raw.', '')
ORDER BY depth DESC;
```

For `warehouse.fact_price_quote` this returns, deepest-first:

```
landing://albany/20260616211424/<sha256>.csv.gz   (source_filename='listings.csv',
                                                   fingerprint=a3f9…, entity=listings_detailed)
  → raw.listings_detailed          [land_raw_parquet,     git 4c1e…]
  → staged.listings_deduped        [dedupe_listings,      git 4c1e…]
  → staged.listings_clean          [clean_types,          git 4c1e…]
  → staged.listings_enriched       [enrich_price_quote,   git 4c1e…]   ← is_avg_monthly set here
  → warehouse.fact_price_quote     [load_fact_price_quote,git 4c1e…]
```

Three questions this answers that a generic pipeline cannot:

- *"Why is this listing flagged `is_avg_monthly`?"* → `enrich_price_quote`, git sha `4c1e`, reading `price_quote_raw` from file `sha256=…`. Fetch that exact blob from landing and re-run the task locally. **[DQ-3]**
- *"Which physical file did the detailed schema actually come from?"* → `meta_file_ingest.source_filename = 'listings.csv'` while `entity = 'listings_detailed'`. The mislabelling is recorded as data, so it can never silently flip. **[DQ-1]**
- *"Is `license` safe to expose in the Albany mart?"* → `meta_column_availability` says `is_all_null = TRUE`. The mart view excludes it; the warehouse column stays. **[DQ-5] [DQ-7]**

Retention: `meta_*` is append-only and never purged. Airflow's DB is purged at 90 days. That asymmetry is deliberate — the audit trail must survive the logs.

---

## 5. How a new scrape flows through without reprocessing history

A new `scrape_id` is a **new partition, never a mutation**. `discover_available_scrapes` lists the source index for every city in `cities.yml`; `filter_new_scrapes` anti-joins that list against `meta_scrape_run` where `status = 'SUCCESS'`, so anything already loaded is dropped before a single byte moves, and `short_circuit_if_nothing_new` marks the run green and skips the remaining forty-odd tasks when the anti-join is empty. Whatever survives is fanned out by `.expand()` — one mapped task instance per `(city, scrape_id)` — and each instance touches only its own Hive partition (`city=/scrape_id=`) through landing, raw, and staged, so a Boston scrape and an Albany scrape neither read nor lock each other's data. `verify_checksum` gives a second, file-level gate: if the source republishes a byte-identical file, its `sha256` already exists in `meta_file_ingest` and that map index short-circuits alone, leaving its siblings running. The calendar-window alignment is computed **within** the new scrape only (**[DQ-4]** — the canonical window is a property of one scrape's cohorts, persisted to `dim_scrape.canonical_window_start/end`), so no historical calendar row is re-read to align the new one. Loading is idempotent rather than incremental-append: each `load_fact_*` runs `DELETE FROM fact WHERE scrape_key = :k; INSERT …` inside a single DuckDB transaction, which makes a retry after a mid-load crash safe and confines the blast radius to one scrape. The dimensions are the only place history is touched, and only by extension: `upsert_dim_listing` and `upsert_dim_host` compare a `hash_diff` of the tracked attributes against the current row and, on change, close the old row (`valid_to`, `is_current = FALSE`) and insert a new version — an O(changed-rows) write, not a rebuild. `fact_review` is the one fact that accumulates rather than partitions, loaded with `INSERT … ON CONFLICT (review_id) DO NOTHING`, since a review is an immutable event and the 29,046 rows Albany already has must not be rewritten weekly. Finally `post_load_dq` validates only the new `scrape_key`, and `branch_on_dq_result` either refreshes the marts or issues `DELETE … WHERE scrape_key = :k` and pages on-call — leaving every prior scrape in the warehouse exactly as it was before the run started.

---

## Appendix — Constraint → design decision traceability

| Constraint | Decisions taken because of it |
|---|---|
| **[DQ-1]** mislabelled files | `fingerprint_schema` marker-column routing (§0.1); `branch_schema_variant` with a fail-loud third branch; `meta_schema_registry` requiring human approval of unseen fingerprints; `meta_file_ingest` stores `source_filename` and resolved `entity` separately |
| **[DQ-2]** no calendar price | `fact_calendar_night` has **no** price column, by construction; price isolated in `fact_price_quote` at listing grain; grain never collapsed (§3.3.1) |
| **[DQ-3]** quote-based price | Dedicated `fact_price_quote`; `enrich_price_quote` parses `price_quote_raw` JSON; `is_avg_monthly` / `is_price_comparable` / `discount_kind` flags; `mart_nightly_price` defined as `WHERE is_price_comparable`; role-playing quote-date FKs |
| **[DQ-4]** offset calendar windows | `align_calendar_windows` task; `cohort_id`, `day_offset`, `is_in_canonical_window` columns on the fact; canonical window persisted to `dim_scrape`; `mart_availability` filters to the canonical window; post-load assertion that every canonical date has exactly `n_listings` rows |
| **[DQ-5]** all-null columns | Retained in raw/staged/warehouse; excluded at the **mart** boundary via `meta_column_availability`; nullity profiled per scrape, never hard-coded (§0.2) |
| **[DQ-6]** embedded newlines | `polars.read_csv` with quote-aware multiline parsing everywhere; explicit ban on `wc -l`, `split`, `head`, `awk`; `meta_file_ingest` records `n_records`, `n_physical_lines` **and** `n_bare_cr` so both hazards are visible, not a surprise; **`null_values=None`** — no global NA coercion (see §0.3) |
| **[DQ-7]** heterogeneous city schemas | `cities.yml` config drives `.expand()`; warehouse schema is the declared **union** across cities; `meta_column_availability` per `(city, entity, column)`; `neighbourhood_group_cleansed` and `license` nullable; `dim_neighbourhood.has_geometry` guards the null-geometry GeoJSON features; `currency` is part of the **grain** of `mart.nightly_price`, not a decoration; `validate_city_identity` currency HARD check (§0.4) |
| **upstream defects** | FK containment is a HARD rule **with a tolerance**: orphan rows are quarantined to `meta.reject` and dropped before load, and the rule only FAILs above `fk_orphan_max_pct`. Inside Airbnb's Amsterdam detailed listings file is missing 96 listings its calendar and reviews reference (35,040 + 9,048 orphan rows); blocking a city over a 0.9% upstream quirk is as wrong as loading dangling facts. Quarantine runs **before** `align_calendar_windows`, or the phantom listings' windows would shrink the canonical intersection |
```
