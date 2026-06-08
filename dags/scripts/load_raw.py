"""
Raw load: JSONL bronze files -> DuckDB raw schema.

This is the thin EL->T handoff. Bronze (Python) lands raw JSONL files; this
script loads them into DuckDB unchanged (opaque JSON payload + audit columns),
and dbt takes over from the ``raw`` schema for all typing/cleaning/modeling.

It is the canonical "land raw, then transform in the warehouse" pattern — the
DuckDB equivalent of a Snowflake ``COPY INTO`` from a stage into a raw table.
DuckDB reads newline-delimited JSON natively (``read_json``), so there is no
Python parse/round-trip: the file is loaded directly into the raw table.

Run by the dbt venv's Python (see docker-compose.yml) so a single DuckDB
version touches the warehouse file:

    /opt/airflow/dbt_venv/bin/python load_raw.py --date 2026-06-01
"""

from __future__ import annotations

import argparse
from datetime import datetime
from pathlib import Path

import duckdb

BRONZE_ROOT = Path("/opt/airflow/data/bronze")
DB_PATH = Path("/opt/airflow/data/processed/warehouse.duckdb")

# bronze folder -> raw table name. Both are fixed/trusted (never user input),
# so they are safe to interpolate into SQL identifiers below.
ENTITIES = {
    "products": "products",
    "carts": "carts",
    "users": "users",
}


def load(run_date: str) -> None:
    # Validate the date up front: this also guarantees run_date is a safe,
    # fixed-shape literal before it is interpolated into the file path / SQL.
    datetime.strptime(run_date, "%Y-%m-%d")

    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(DB_PATH))
    try:
        con.execute("CREATE SCHEMA IF NOT EXISTS raw")
        for folder, table in ENTITIES.items():
            jsonl_path = BRONZE_ROOT / folder / f"{folder}_{run_date}.jsonl"

            # raw column is JSON: the nested payload object is stored as-is, so
            # dbt staging can use ->> path operators. Audit columns stay typed.
            con.execute(
                f"""
                CREATE TABLE IF NOT EXISTS raw.{table} (
                    raw           JSON,
                    _ingested_at  VARCHAR,
                    _logical_date VARCHAR,
                    _source       VARCHAR
                )
                """
            )

            # Idempotent: clear this partition before reloading it.
            con.execute(
                f"DELETE FROM raw.{table} WHERE _logical_date = ?", [run_date]
            )

            # Native NDJSON load — no Python round-trip. Declaring the columns
            # keeps the load pinned to the 4-field envelope; `raw` is taken as
            # an opaque JSON subtree regardless of what the payload contains.
            con.execute(
                f"""
                INSERT INTO raw.{table}
                SELECT raw, _ingested_at, _logical_date, _source
                FROM read_json(
                    '{jsonl_path}',
                    format = 'newline_delimited',
                    columns = {{
                        'raw': 'JSON',
                        '_ingested_at': 'VARCHAR',
                        '_logical_date': 'VARCHAR',
                        '_source': 'VARCHAR'
                    }}
                )
                """
            )

            n = con.execute(
                f"SELECT count(*) FROM raw.{table} WHERE _logical_date = ?",
                [run_date],
            ).fetchone()[0]
            print(f"raw.{table}: loaded {n} rows for {run_date}")
    finally:
        con.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True, help="logical date YYYY-MM-DD")
    args = parser.parse_args()
    load(args.date)
