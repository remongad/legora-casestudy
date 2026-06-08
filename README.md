# Legora Data Platform — Section 1 (Platform Architecture)

A proof-of-concept data platform: hand-rolled Python ingestion lands raw data
in a medallion **bronze** layer, a thin loader stages it into a warehouse, and
**dbt** owns every layer above raw (silver → gold) with enforced contracts,
tests, and lineage. Orchestrated by Apache Airflow.

DuckDB stands in for Snowflake locally — the dbt SQL is identical; only the
connection profile differs in production.

---

## Architecture

```
Source API
   │  Python EL (hand-rolled, Airflow DAG: bronze_ingest)
   ▼
BRONZE   data/bronze/<entity>/<entity>_<date>.jsonl  ← raw JSON envelope, immutable
   │  load_raw.py  (JSONL → DuckDB raw schema; the EL→T handoff)
   ▼
DuckDB (Snowflake stand-in)
   │  dbt  (Airflow DAG: warehouse_transform → dbt build)
   ├─ SILVER  staging/    stg_fakestore__{products,cart_items,users}   contracts + tests
   ├─          intermediate/  int_order_line_items   (PIT join, built once, reused)
   └─ GOLD    marts/      revenue_by_category · product_performance · customer_summary
```

Two Airflow DAGs, chained on the same `logical_date` via `ExternalTaskSensor`:

- **`bronze_ingest`** — fetch each entity → write JSONL envelope files (parallel tasks).
- **`warehouse_transform`** — `wait_for_bronze` → `load_raw` → `dbt build`. (dbt
  packages are resolved once at container startup, not as a runtime task — see below.)

---

## Why this shape

**Bronze is hand-rolled Python; everything above bronze is dbt.** That split is
deliberate:

- **Bronze (Python)** keeps raw data *immutable and schema-change-proof*. Each
  line is one record nested under an opaque `raw` key in a 4-field JSONL
  envelope, so the bronze shape never breaks when the upstream API evolves. No
  typing or cleaning here. (Why JSONL and not Avro/Parquet, and when that
  changes — see [docs/landing-zone-decisions.md](docs/landing-zone-decisions.md).)
- **Silver/Gold (dbt)** is set-based SQL transformation — exactly dbt's job. It
  gives us, for free, the four things the platform is judged on:
  - **Naming** — `stg_<source>__<entity>` convention, snake_case typed columns.
  - **Grain** — documented per model (e.g. cart_items = one row per
    cart×product×date).
  - **Reusability** — `int_order_line_items` builds the enrichment join *once*;
    all three marts `ref()` it. Join logic is never repeated.
  - **Contracts between layers** — dbt `contract: enforced` on staging and marts
    pins column names and types; the build fails if a model drifts from its
    declared schema.

**The bronze→warehouse seam (`load_raw.py`)** is the canonical "land raw, then
transform in-warehouse" pattern — the DuckDB equivalent of Snowflake
`COPY INTO`. DuckDB reads the JSONL natively (`read_json`, no Python
round-trip), landing raw in a DuckDB `raw` schema (one JSON column + audit
columns); dbt staging parses/types it in SQL.

**Point-in-time (PIT) joins.** `int_order_line_items` joins cart items, products,
and users on the *same* `logical_date`, so revenue uses the prices and user data
current at ingestion — not whatever the latest run holds.

**Why not dlt here?** The source is a small, full-dump, no-auth, stable-shape
REST API — dlt's strengths (schema evolution, incremental cursors, nested
normalization, verified connectors) buy nothing. For Legora's real sources
(Salesforce / Intercom / Posthog and the product Postgres DB) this bronze layer
would be replaced by dlt — see the design doc for the per-source-class decision
and the CDC-vs-query-based reasoning for Postgres.

---

## Layers & storage

| Layer | Tool | Location | Purpose |
|-------|------|----------|---------|
| Bronze | Python (stdlib json) | `data/bronze/<entity>/*.jsonl` | Raw JSON envelope, immutable, schema-proof |
| Raw (warehouse) | `load_raw.py` + DuckDB | `raw.{products,carts,users}` | Landed raw, one JSON column |
| Silver | dbt (views) | schema `staging` | Cleaned, typed, renamed; **contracts enforced** |
| Intermediate | dbt (table) | schema `intermediate` | PIT enrichment join, computed once, reused by all marts |
| Gold | dbt (tables) | schema `marts` | Analytics-ready metrics; **contracts enforced** |

---

## Data quality (dbt tests, run by `dbt build`)

- `not_null` on all keys and business-critical fields.
- `dbt_utils.unique_combination_of_columns` on every model's grain.
- `relationships`: every `cart_items.product_id` exists in products.
- `dbt_utils.accepted_range`: `price > 0`, `quantity > 0`.

A failing test fails the build, so bad data never reaches the gold marts.

---

## How to run

Prerequisites: Docker Desktop.

```bash
cd legora-casestudy
docker compose up          # installs Airflow deps, builds the dbt venv, starts Airflow
open http://localhost:8080 # login: admin / admin

# DAGs are unpaused. Trigger bronze; warehouse_transform follows automatically
# once bronze completes (same logical_date).
docker compose exec airflow airflow dags trigger bronze_ingest
```

Inspect results (DuckDB warehouse file is at `data/processed/warehouse.duckdb`):

```bash
docker compose exec airflow /opt/airflow/dbt_venv/bin/python - <<'PY'
import duckdb
con = duckdb.connect("/opt/airflow/data/processed/warehouse.duckdb")
print(con.sql("SELECT * FROM marts.revenue_by_category ORDER BY total_revenue DESC"))
PY
```

Generate dbt docs / lineage (also the substrate for the Section 2 AI layer):

```bash
docker compose exec airflow bash -c \
  "cd /opt/airflow/dbt && /opt/airflow/dbt_venv/bin/dbt docs generate --profiles-dir ."
```

Tear down: `docker compose down`.

---

## Project structure

```
legora-casestudy/
├── dags/
│   ├── bronze_ingest.py          # Python EL → JSONL (hand-rolled)
│   ├── warehouse_transform.py    # load_raw → dbt build
│   └── scripts/load_raw.py       # JSONL → DuckDB raw schema
├── dbt/
│   ├── dbt_project.yml · profiles.yml · packages.yml
│   ├── macros/generate_schema_name.sql
│   └── models/
│       ├── staging/        # SILVER  (+ _sources.yml, _staging__models.yml)
│       ├── intermediate/   # int_order_line_items (PIT join)
│       └── marts/          # GOLD    (+ _marts__models.yml)
├── docker-compose.yml            # Airflow + isolated dbt venv
├── requirements.txt
└── data/  logs/  plugins/        # runtime (gitignored)
```

---

## Assumptions & shortcuts (POC)

- Source API is a stable full dump (no pagination/auth/incremental) — the
  reason bronze is hand-rolled rather than dlt.
- DuckDB stands in for Snowflake; dbt models are unchanged in production.
- `SequentialExecutor` + SQLite metadata DB for Airflow — tasks run
  sequentially, which also serializes DuckDB writes (single-writer). Production
  would use `LocalExecutor`/`CeleryExecutor` + Postgres metadata DB.
- The dbt venv is built on container start (slow cold start); production would
  pre-bake it into a custom image.
- Marts are full-rebuild tables; at scale these become incremental models
  (append for events, `insert_overwrite` by partition) — see the design doc.
