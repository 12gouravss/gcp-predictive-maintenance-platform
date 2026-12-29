"""
Builds a small local copy to try the DAG, without the original download and without a cloud account:
the raw CSV and an existing warehouse, both from the saved tables in demo/data.

    python orchestration/sample.py orchestration/data
"""
import sys
from pathlib import Path

import duckdb

REPO = Path(__file__).resolve().parents[1]
RAW = {"cycle_id": "UDI", "product_serial": "Product ID", "product_type": "Type", "air_temp_k": "Air temperature [K]",
       "process_temp_k": "Process temperature [K]", "rotational_speed_rpm": "Rotational speed [rpm]", "torque_nm": "Torque [Nm]",
       "tool_wear_min": "Tool wear [min]", "machine_failure_raw": "Machine failure",
       "twf": "TWF", "hdf": "HDF", "pwf": "PWF", "osf": "OSF", "rnf": "RNF"}


def build(folder, loaded=9000):
    """The warehouse knows the first `loaded` batch cycles and one live event, the raw file has all 10,000."""
    folder = Path(folder)
    (folder / "raw").mkdir(parents=True, exist_ok=True)
    (folder / "warehouse.duckdb").unlink(missing_ok=True)
    with duckdb.connect(str(folder / "warehouse.duckdb")) as con:
        con.execute("SET TimeZone = 'UTC'; CREATE SCHEMA ai4i_warehouse")
        for table in sorted((REPO / "demo/data").iterdir()):
            con.execute(f"CREATE TABLE ai4i_warehouse.{table.name} AS SELECT * FROM '{table}/*.parquet'")
        fact = "ai4i_warehouse.fact_machine_cycle"
        names = ", ".join(f'{old} AS "{new}"' for old, new in RAW.items())
        con.execute(f"COPY (SELECT {names} FROM {fact} ORDER BY cycle_id) TO '{folder}/raw/ai4i2020.csv' (HEADER)")
        con.execute(f"ALTER TABLE {fact} ADD COLUMN event_id VARCHAR; ALTER TABLE {fact} ADD COLUMN event_ts TIMESTAMPTZ")
        con.execute(f"DELETE FROM {fact} WHERE cycle_id > {loaded}")
        con.execute(f"INSERT INTO {fact} SELECT * REPLACE ('live-1' AS event_id, 1.5 AS torque_nm) FROM {fact} WHERE cycle_id = 5")


if __name__ == "__main__":
    build(sys.argv[1] if len(sys.argv) > 1 else REPO / "orchestration/data")
