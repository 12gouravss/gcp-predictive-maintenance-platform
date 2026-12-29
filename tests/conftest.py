import sys
import types
from pathlib import Path

import duckdb
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "consumer")]


class FakeBigQuery:
    """Stands in for BigQuery, so the service can be tested without a cloud account."""

    def __init__(self, project=None):
        self.rows, self.errors = {}, []

    def insert_rows_json(self, table, rows, row_ids):
        if self.errors:
            return self.errors
        for key, row in zip(row_ids, rows):
            self.rows.setdefault(key, row)      # same id twice = one row, like the insert ID in BigQuery
        return []


@pytest.fixture
def service(monkeypatch):
    from google.cloud import bigquery
    monkeypatch.setattr(bigquery, "Client", FakeBigQuery)
    sys.modules.pop("main", None)
    import main
    return types.SimpleNamespace(client=main.app.test_client(), bq=main.bq, main=main)


@pytest.fixture
def warehouse():
    """The saved warehouse tables in DuckDB, under the same names as in BigQuery."""
    con = duckdb.connect()
    con.execute("SET TimeZone='UTC'; CREATE SCHEMA ai4i_warehouse")
    for folder in (ROOT / "demo" / "data").iterdir():
        con.execute(f"CREATE TABLE ai4i_warehouse.{folder.name} AS SELECT * FROM '{folder}/*.parquet'")
    fact = "ai4i_warehouse.fact_machine_cycle"
    con.execute(f"ALTER TABLE {fact} ADD COLUMN IF NOT EXISTS event_id VARCHAR")
    con.execute(f"ALTER TABLE {fact} ADD COLUMN IF NOT EXISTS event_ts TIMESTAMPTZ")
    return con
