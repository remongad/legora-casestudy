"""
Bronze Layer — Raw Ingestion DAG
================================
Hand-rolled Python EL. Fetches data from a source REST API and persists each
record inside a stable JSONL envelope, partitioned by Airflow ``logical_date``.

This is the deliberate boundary in the platform: bronze is owned by Python and
keeps raw data immutable and schema-change-proof. Everything above bronze
(staging/intermediate/marts) is owned by dbt in the warehouse.

Output layout:
    data/bronze/
        products/products_<logical_date>.jsonl
        carts/carts_<logical_date>.jsonl
        users/users_<logical_date>.jsonl

Design decisions:
  - One JSON object per line. The full API record is nested under a single
    ``raw`` key and is treated as opaque — we never enumerate or type its inner
    fields here. The envelope's top-level shape (raw + 3 audit fields) never
    changes regardless of how the upstream API evolves. Schema enforcement
    happens later, in dbt staging — not at ingest time.
  - Audit fields (_ingested_at, _logical_date, _source) are kept as top-level
    keys so they remain queryable without touching the payload.
  - Files are overwritten on re-run for the same logical_date — ingestion is
    idempotent.
  - No cleaning or typing here. That is the staging layer's responsibility.

Why JSONL (not Avro) for an opaque landing zone: the payload is deliberately
opaque, so Avro's signature feature — an enforced, evolving record schema —
is unused, leaving only its costs (binary, a fastavro dependency, awkward
warehouse loads). JSONL is human-readable/greppable, dependency-free, and loads
natively via DuckDB ``read_json`` (Snowflake ``COPY INTO`` in production). At
millions of rows this tier would move to date-partitioned Parquet; see
docs/landing-zone-decisions.md.

Why hand-rolled (not dlt) for this source: the source is a small, full-dump,
no-auth, stable-shape REST API. dlt's strengths (schema evolution, incremental
cursors, nested normalization, verified connectors) buy nothing here. For the
real heterogeneous SaaS sources (Salesforce/Intercom/Posthog) and the product
Postgres DB, this layer would be replaced by dlt — see the design doc.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta
from pathlib import Path

import requests
from airflow.decorators import dag, task

log = logging.getLogger(__name__)

BRONZE_ROOT = Path("/opt/airflow/data/bronze")
BASE_URL = "https://fakestoreapi.com"


def _fetch(endpoint: str) -> list[dict]:
    """Fetch the full API response and return a list of dicts."""
    resp = requests.get(f"{BASE_URL}{endpoint}", timeout=30)
    resp.raise_for_status()
    return resp.json()


def _to_envelope(records: list[dict], logical_date: datetime, source: str):
    """Wrap each raw API record into the bronze envelope, lazily.

    Yields one dict at a time so the writer never holds a second full copy of
    the dataset in memory. ``raw`` carries the untouched API record as a nested
    object — opaque to this layer. _ingested_at is computed once so every record
    in the batch shares an identical timestamp.
    """
    ingested_at = datetime.utcnow().isoformat()
    run_date = logical_date.strftime("%Y-%m-%d")
    for r in records:
        yield {
            "raw": r,
            "_ingested_at": ingested_at,
            "_logical_date": run_date,
            "_source": source,
        }


def _write_jsonl(envelope, out_path: Path) -> None:
    """Write an iterable of envelope dicts as newline-delimited JSON (lazily)."""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with open(out_path, "w", encoding="utf-8") as f:
        for rec in envelope:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")


@dag(
    dag_id="bronze_ingest",
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
        "owner": "data-platform",
    },
    tags=["bronze", "ingestion", "medallion"],
    doc_md="""
## Bronze Ingest DAG

Pulls raw data from the source API and writes JSONL envelope files to the bronze
layer, partitioned by `logical_date`. Each line is one record nested under an
opaque `raw` key, so the envelope shape never changes even as the API evolves.

No cleaning or typing here — that is dbt staging's job.

Downstream: **warehouse_transform** loads bronze into DuckDB and runs dbt.
""",
)
def bronze_ingest():

    @task()
    def ingest_products(logical_date=None) -> str:
        run_date = logical_date.strftime("%Y-%m-%d")
        out_path = BRONZE_ROOT / "products" / f"products_{run_date}.jsonl"
        raw = _fetch("/products")
        _write_jsonl(_to_envelope(raw, logical_date, "fakestoreapi/products"), out_path)
        log.info("Wrote %d products -> %s", len(raw), out_path)
        return str(out_path)

    @task()
    def ingest_carts(logical_date=None) -> str:
        run_date = logical_date.strftime("%Y-%m-%d")
        out_path = BRONZE_ROOT / "carts" / f"carts_{run_date}.jsonl"
        raw = _fetch("/carts")
        _write_jsonl(_to_envelope(raw, logical_date, "fakestoreapi/carts"), out_path)
        log.info("Wrote %d carts -> %s", len(raw), out_path)
        return str(out_path)

    @task()
    def ingest_users(logical_date=None) -> str:
        run_date = logical_date.strftime("%Y-%m-%d")
        out_path = BRONZE_ROOT / "users" / f"users_{run_date}.jsonl"
        raw = _fetch("/users")
        _write_jsonl(_to_envelope(raw, logical_date, "fakestoreapi/users"), out_path)
        log.info("Wrote %d users -> %s", len(raw), out_path)
        return str(out_path)

    ingest_products()
    ingest_carts()
    ingest_users()


bronze_ingest()
