<!-- Optional banner image — drop a file at docs/img/banner.png and uncomment:
![Inside Airbnb Data Platform](docs/img/banner.png)
-->

# Inside Airbnb — End-to-End Analytics Platform

![Main architecture diagram](archi.png)

A production-style data platform built on the [Inside Airbnb](https://insideairbnb.com) datasets:
a **multi-city ETL pipeline** lands and models raw scrapes into a **DuckDB star schema**, a
**Streamlit app** turns that warehouse into exploratory and statistical analysis, and a
**local-LLM AI analyst** answers questions in plain English via read-only text-to-SQL.

Everything is **read-only by construction** downstream of the warehouse, every scrape is
**incremental and fully lineage-tracked**, and the modelling encodes the dataset's real traps
(mislabelled files, non-nightly prices, offset calendar windows, per-city schemas) so a wrong
query is hard to write.

> Deep-dives live in **[ARCHITECTURE.md](ARCHITECTURE.md)** (pipeline design + star schema) and
> **[DATA_DICTIONARY.md](DATA_DICTIONARY.md)** (source-data assessment). This file is the map and
> the how-to-run.

---

## Architecture at a glance

```
  Inside Airbnb                ┌─────────── Apache Airflow (orchestration) ───────────┐
  (HTTP + local CSV)           │  discover → filter-new → fetch → fingerprint → land   │
        │                      │  → profile → validate → clean → align → enrich → load │
        ▼                      └───────────────────────────────┬───────────────────────┘
  ①  INGEST ─▶ ②  RAW ─▶ ③  STAGED ─▶ ④  WAREHOUSE (DuckDB star schema) ─▶ ⑤  MARTS
     landing     Parquet    typed        dims + 4 fact grains + meta/lineage    query-ready views
     (WORM)      (all-str)  (Polars)                    │
                                                        ├──▶  ⑥  EDA + Statistics  (Streamlit)
                                                        └──▶  ⑦  AI Analyst        (LangGraph + Llama)
```

| Layer | Tech | What it does |
|---|---|---|
| **Ingestion & ETL** | Airflow · Polars · PyArrow | Multi-city, incremental per `scrape_id`; schema detected by column fingerprint, not filename |
| **Warehouse** | DuckDB (star schema) | Conformed dims + 4 fact grains; idempotent loads; append-only `meta` lineage store |
| **Marts** | DuckDB views | Query-ready semantic layer that encodes the domain rules (comparable prices, canonical calendar window, currency in the grain) |
| **Analytics** | Streamlit · Plotly · SciPy · statsmodels | Exploratory EDA + statistical modelling over the marts |
| **AI Analyst** | LangGraph · Llama (Ollama/Groq) · DuckDB | Natural language → read-only SQL → business answer, with conversation memory |

---

## Repository layout

```
config/cities.yml        multi-city registry — add a city here, not in code
data/albany/             committed source CSVs for the local-drop city
dags/ia_ingest_dag.py    thin Airflow shell; all logic delegated to pipeline.tasks
pipeline/                the ETL library (no Airflow imports — independently testable)
  fetch · ingest · schema_registry · profiling · validate · transform · warehouse · meta · tasks
sql/                     analytics.sql, validate_warehouse.sql
tools/                   build_marts.py, lineage.py (source-to-sink lineage)
tests/                   one regression test per data-quality constraint
eda/                     Streamlit app: EDA (§4) + statistical modelling (§5) + AI Analyst tab
  app.py · data.py · sections/*.py · analyst/ (standalone Anthropic variant)
chat_agent/              the AI Analyst agent (LangGraph + local Llama)  — see chat_agent/README.md
lake/                    generated warehouse + zones (gitignored, ~1 GB, reproducible)
DBui.py                  open the DuckDB web UI on a snapshot copy
ARCHITECTURE.md · DATA_DICTIONARY.md
```

---

## Components

### 1 · ETL pipeline (`pipeline/`, `dags/`)
Airflow-orchestrated, Polars-processed. Reads Inside Airbnb scrapes through immutable **landing →
raw → staged → warehouse → marts** zones. Schema is detected by **column fingerprint** (an unknown
fingerprint fails loudly and needs human approval), reads use **Polars, never pandas** (to avoid
silent null coercion), and every row carries lineage back to the exact source file and git SHA.
New scrapes are **new partitions, never mutations** — an anti-join gate short-circuits anything
already loaded. Full rationale in **[ARCHITECTURE.md](ARCHITECTURE.md)**.

### 2 · Warehouse & marts (DuckDB)
A star schema: conformed dimensions (`dim_listing`/`dim_host` are SCD2) and **four fact grains**
kept deliberately separate — `fact_listing_snapshot`, `fact_price_quote`, `fact_calendar_night`
(no price column, by design), `fact_review` (accumulating). The `mart.*` views are the query
surface: `listing_master`, `nightly_price`, `neighbourhood_agg`, `listing_occupancy`, `outlier`,
`host_concentration`. An append-only `meta` schema stores profiles, DQ results, and lineage.

### 3 · EDA & statistical modelling (`eda/`)
A Streamlit app over the marts. Sections:

| Section | Focus |
|---|---|
| **Overview** | Pipeline health + what the warehouse holds |
| **🤖 AI Analyst** | Chat with the warehouse in natural language (component 5) |
| **4.1 Distributions** | Summary statistics & distributions |
| **4.2 Geographic** | Spatial analysis, per-city maps |
| **4.3 Temporal** | Seasonal & time trends |
| **4.4 Hosts** | Host / supply-side analysis |
| **4.5 Reviews** | Review / demand-side analysis |
| **5.1 Hypothesis Testing** | t-tests, Mann-Whitney, ANOVA, Kruskal-Wallis |
| **5.2 CIs & Effect Sizes** | Confidence intervals, bootstrap, effect sizes |
| **5.3 Drivers & Regression** | Correlation, OLS regression, VIF |
| **5.4 Multi-City Comparisons** | Cross-market price-premium comparison with Bonferroni/FDR correction + divergence detection |

Every chart is built on `mart.*` views, so it cannot quietly average euros into dollars or blend
average-monthly quotes into a nightly mean.

### 4 · AI Analyst agent (`chat_agent/`)
A small **LangGraph** agent (`recall → analyst → memory`) that runs a **Llama** model over an
OpenAI-compatible endpoint — local **Ollama** (offline, default) or hosted **Groq** (free, no
install). It converts a question to **one read-only `SELECT`** over DuckDB (guarded: single
statement, `SELECT`/`WITH` only, `read_only` connection), runs it, and has the LLM explain the
rows in business English — with a corrective retry if the SQL errors. It's embedded as the
**🤖 AI Analyst** tab and also runnable standalone. Details in **[chat_agent/README.md](chat_agent/README.md)**.

<!-- Screenshots (add later): docs/img/eda-app.png, docs/img/ai-analyst.png -->

---

## Quick start

**Prerequisites:** Python 3.10+, Docker (for the pipeline), and — for the AI Analyst — either
[Ollama](https://ollama.com) installed or a free [Groq](https://console.groq.com/keys) key.
The warehouse (`lake/ia.duckdb`) is generated, not committed, so build it first.

### 1) Build the warehouse (ETL pipeline)

Bring up Airflow:

```bash
docker compose build                 # installs polars/duckdb/pyarrow into the Airflow image
docker compose up -d                 # Airflow webserver on :8080  (login airflow / airflow)
```

#### Configure the city

Cities are registered in **`config/cities.yml`** (add a city here, not in code). One block per city:

```yaml
cities:
  - slug: athens
    name: Athens
    region: Attica
    country: Greece
    currency: EUR                 # ISO-4217 3-letter code — 'EUR' / 'USD', NEVER 'EURO'
    timezone: Europe/Athens       # a valid IANA timezone
    source_url: "https://data.insideairbnb.com/greece/attica/athens"
    scrape_date: "2026-06-28"     # from insideairbnb.com/get-the-data
    expected_calendar_days: 365
```

The **city-identity guard** (`validate_raw_contract`) will quarantine the run if the config is wrong, so get these right:

- **`currency` must be the exact ISO code** the data quotes in (`EUR`, `USD`, …). `EURO`, `Euro` or `€` fail the `city_currency_matches_quotes` HARD rule.
- Set **exactly one** source: `source_url` + `scrape_date` (HTTP download) **or** `source_dir` (local CSVs, e.g. `data/albany/`).
- Take `scrape_date` from [insideairbnb.com/get-the-data](https://insideairbnb.com/get-the-data/).

> ⚠️ **Before running, stop Streamlit and the AI agent.** DuckDB is single-writer — a read-only app holding `lake/ia.duckdb` blocks the `load_fact_*` write step (`Could not set lock on file …`). See [§ Troubleshooting](#troubleshooting).

#### Trigger the `ia_ingest` DAG (UI or CLI)

**A) Airflow UI (recommended):**

1. Open **http://localhost:8080**, log in **`airflow` / `airflow`**.
2. Find the **`ia_ingest`** DAG and toggle it **On** (unpause).
3. Click the DAG → **▶ Trigger DAG w/ config**, and paste the city slug:
   ```json
   { "city": "athens" }
   ```
   - Add `"bootstrap": true` **only** when the city ships a **new/unseen schema** (its column fingerprint isn't approved yet). Cities that reuse a known schema (e.g. any European city after Antwerp) don't need it.
   - Use `{}` (empty config) to run **every** city in `config/cities.yml`.
4. Watch the **Grid** / **Graph** view; click any task → **Logs**.
5. Done when the run is green through **`refresh_marts`** → **`mark_scrape_success`**.

**B) CLI (equivalent):**

```bash
docker compose exec scheduler airflow dags trigger ia_ingest -c '{"city": "athens"}'
# add "bootstrap": true only for a brand-new schema; {} runs every configured city
docker compose exec scheduler airflow dags trigger ia_ingest
```

Verify it on the host:

```bash
pip install -r requirements.txt
python -m pytest tests/ -q                              # data-quality regression tests
duckdb -readonly lake/ia.duckdb < sql/analytics.sql     # analytical use cases
```

### 2) Explore — EDA & statistics app

```bash
pip install -r requirements.txt      # one list covers pipeline, EDA, and agent
streamlit run eda/app.py             # from the project root → http://localhost:8501
```

If a pipeline run is holding the DB (DuckDB is single-writer), point the app at a snapshot:
`EDA_DB_PATH=lake/ia_view.duckdb streamlit run eda/app.py`.

### 3) Ask questions — AI Analyst (Llama)

```bash
pip install -r requirements.txt      # if not already installed above
```

Then pick a backend in `chat_agent/.env`:

- **Local (Ollama):** `ollama pull llama3.1:8b`, set `LLM_PROVIDER=ollama` and `OLLAMA_MODEL=llama3.1:8b`.
- **Hosted (Groq, no install):** get a free key, set `LLM_PROVIDER=groq` and `GROQ_API_KEY=...`.

> ⚠️ **Use a capable model.** Text-to-SQL over this 30-table schema needs a decent model.
> **Recommended: `llama3.1:8b` (local) or `llama-3.3-70b-versatile` (Groq).** Tiny models
> (`llama3.2:3b`/`1b`) run fast but write unreliable SQL and loose answers — fine for a quick
> demo, not for accurate results. Set the model with `OLLAMA_MODEL` (Ollama) or `LLM_MODEL` (any).

Use it from the **🤖 AI Analyst** tab in the Streamlit app, or run a standalone check:
`python chat_agent/smoke_test.py`.

### (optional) Browse the warehouse

```bash
python DBui.py                       # DuckDB web UI at http://localhost:4213 (on a snapshot copy)
```

---

## Data-quality constraints

The pipeline is built around seven traps in the source data; each is enforced at a specific layer
and backed by a regression test in `tests/`.

| | Constraint | Handling |
|---|---|---|
| **DQ-1** | `listings.csv` / `listings(detailed).csv` are mislabelled | Route by column fingerprint, never filename |
| **DQ-2** | `calendar.csv` has no price | `fact_calendar_night` has no price column, by construction |
| **DQ-3** | `price` is a booking quote, not a nightly rate | Isolated in `fact_price_quote`; `mart.nightly_price` = `WHERE is_price_comparable` |
| **DQ-4** | Calendar windows are offset across listings | `align_calendar_windows` → canonical window; marts filter to it |
| **DQ-5** | ~14 columns entirely null | Kept in warehouse, excluded at the mart boundary via metadata |
| **DQ-6** | Embedded newlines in quoted CSV fields | Polars quote-aware parsing; never line-split |
| **DQ-7** | Cities differ in available columns | Warehouse schema is the declared **union**; per-city exposure via metadata |

Full traceability in **[ARCHITECTURE.md](ARCHITECTURE.md)** (appendix).

---

## Troubleshooting

Common issues when running the pipeline, and the fix:

| Symptom (in the task log) | Cause | Fix |
|---|---|---|
| `Could not set lock on file "…/ia.duckdb"` at `build_staged` / `load_fact_*` | A read-only app (Streamlit / the AI agent) holds the DB — DuckDB is single-writer | **Stop Streamlit and the agent**, then re-run. If a zombie connection lingers in the container: `docker compose restart scheduler`, then Clear the task. |
| `HARD data-quality failures … city_currency_matches_quotes=['EUR']` | `currency` in `config/cities.yml` doesn't match the data's ISO code | Set `currency` to the **exact ISO-4217 code** (`EUR`, `USD` — not `EURO`). Config is live-mounted, so no rebuild — just re-run. |
| A task is `upstream_failed` (e.g. `build_staged`) | Its **upstream** failed; the trigger rule is `all_success` | Fix and clear the **upstream** task (the actually-failed one), not the downstream one. |
| Task stuck `up_for_retry` | The failed step keeps hitting the same blocker (usually the DB lock) | Remove the blocker (stop the app), then **Clear** the task to retry immediately instead of waiting for the 5-min retry. |
| Pipeline succeeded but the **new city isn't in the dashboard** | Streamlit cached the DB connection/results at startup | **Restart** `streamlit run eda/app.py` (or press **C** to clear cache). The connection is a point-in-time snapshot. |
| App won't open the DB while a run is loading | The pipeline holds the write lock | Point the app at a snapshot copy: `Copy-Item lake/ia.duckdb lake/ia_view.duckdb -Force` then `EDA_DB_PATH=lake/ia_view.duckdb streamlit run eda/app.py`. |

---

## Tech stack

**Orchestration** Apache Airflow · **Processing** Polars, PyArrow, RapidFuzz · **Warehouse** DuckDB
(star schema) · **Analytics** Streamlit, Plotly, SciPy, statsmodels · **AI Analyst** LangGraph,
LangChain, Llama via Ollama/Groq · **Testing** pytest.
