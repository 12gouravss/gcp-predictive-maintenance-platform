"""The steps of the batch DAG, once for this computer and once for Google Cloud. SQL and Spark jobs are the same files."""
import csv
import os
import subprocess
import sys
from datetime import timedelta
from pathlib import Path

from airflow.exceptions import AirflowFailException
from airflow.providers.standard.operators.python import PythonOperator

REPO = Path(__file__).resolve().parents[1]
MERGE = (REPO / "sql/scripts/06_merge_fact_from_curated.sql").read_text()
FACT, STAGE = "ai4i_warehouse.fact_machine_cycle", "ai4i_warehouse.stg_fact_machine_cycle"
COLUMNS = ["UDI", "Product ID", "Type", "Air temperature [K]", "Process temperature [K]", "Rotational speed [rpm]",
           "Torque [Nm]", "Tool wear [min]", "Machine failure", "TWF", "HDF", "PWF", "OSF", "RNF"]
ONCE = {"retries": 0}                   # wrong data stays wrong, so a check is not repeated


def _unknown(table, dim, key):
    return f"SELECT COUNT(*) FROM {table} f LEFT JOIN ai4i_warehouse.{dim} d ON f.{key} = d.{key} WHERE d.{key} IS NULL"


# Every query counts bad rows, so the right answer is always 0.
STAGING_CHECKS = {
    "the table is not empty": f"SELECT CASE WHEN COUNT(*) = 0 THEN 1 ELSE 0 END FROM {STAGE}",
    "every cycle is there once": f"SELECT COUNT(*) - COUNT(DISTINCT cycle_id) FROM {STAGE}",
    "no important value is missing": f"SELECT COUNT(*) FROM {STAGE} WHERE cycle_id IS NULL OR cycle_ts IS NULL OR risk_level IS NULL",
    "readings are possible": f"SELECT COUNT(*) FROM {STAGE} WHERE air_temp_k NOT BETWEEN 250 AND 350 OR torque_nm < 0 OR rotational_speed_rpm <= 0",
    "every machine is known": _unknown(STAGE, "dim_machine", "machine_id"),
    "every failure mode is known": _unknown(STAGE, "dim_failure_mode", "failure_mode_code"),
    "at most a tenth of the known cycles is gone":
        f"SELECT CASE WHEN (SELECT COUNT(*) FROM {STAGE}) < 0.9 * (SELECT COUNT(*) FROM {FACT} WHERE event_id IS NULL) THEN 1 ELSE 0 END",
}
WAREHOUSE_CHECKS = {
    "every loaded cycle arrived with the same values":
        f"SELECT COUNT(*) FROM {STAGE} s LEFT JOIN {FACT} f ON f.cycle_id = s.cycle_id AND f.event_id IS NULL "
        "WHERE f.cycle_id IS NULL OR f.torque_nm <> s.torque_nm OR f.risk_level <> s.risk_level",
    "batch cycles are there once": f"SELECT COUNT(*) - COUNT(DISTINCT cycle_id) FROM {FACT} WHERE event_id IS NULL",
    "live events are there once": f"SELECT COUNT(event_id) - COUNT(DISTINCT event_id) FROM {FACT}",
}


def check_header(first_line):
    names = next(csv.reader([first_line.lstrip("\ufeff")]), [])
    missing = [c for c in COLUMNS if c not in names]
    if missing:
        raise AirflowFailException(f"Columns missing in the raw file: {missing}")


class LocalSteps:
    """Folders under BATCH_DATA: raw/ai4i2020.csv, processed/, curated/ and warehouse.duckdb."""

    def __init__(self):
        self.data = Path(os.getenv("BATCH_DATA", REPO / "orchestration" / "data"))

    def _task(self, name, work, **kwargs):
        return PythonOperator(task_id=name, python_callable=work, **kwargs)

    def _spark(self, name, job, source, target):
        def work():
            here = {**os.environ, "PYSPARK_PYTHON": sys.executable,            # the same Python for Spark's helpers
                    "PYSPARK_SUBMIT_ARGS": "--master local[*] --conf spark.sql.shuffle.partitions=4 --conf spark.ui.enabled=false pyspark-shell"}
            subprocess.run([sys.executable, str(REPO / "batch" / job), str(self.data / source), str(self.data / target)],
                           check=True, env=here)
        return self._task(name, work)

    def _connect(self):
        import duckdb
        con = duckdb.connect(str(self.data / "warehouse.duckdb"))
        con.execute("SET TimeZone = 'UTC'")
        return con

    def check_source(self):
        def work():
            with (self.data / "raw/ai4i2020.csv").open(encoding="utf-8-sig") as f:
                check_header(f.readline())
        return self._task("check_source", work, **ONCE)

    def clean(self):
        return self._spark("clean", "transform.py", "raw/ai4i2020.csv", "processed")

    def enrich(self):
        return self._spark("enrich", "enrich.py", "processed", "curated")

    def load_staging(self):
        def work():
            with self._connect() as con:
                con.execute(f"CREATE OR REPLACE TABLE {STAGE} AS SELECT * FROM '{self.data}/curated/fact_machine_cycle/*.parquet'")
        return self._task("load_staging", work)

    def merge(self):
        def work():
            import sqlglot
            with self._connect() as con:
                con.execute(sqlglot.transpile(MERGE, read="bigquery", write="duckdb")[0])
        return self._task("merge", work)

    def check(self, name, checks):
        def work():
            with self._connect() as con:
                bad = {text: n for text, query in checks.items() if (n := con.execute(query).fetchone()[0])}
            if bad:
                raise AirflowFailException(f"Failed checks, with the number of bad rows: {bad}")
        return self._task(name, work, **ONCE)


class GcpSteps:
    """Needs the variables BATCH_PROJECT, BATCH_REGION and BATCH_BUCKETS (the names before -raw, -processed, -curated)."""

    def __init__(self):
        self.project = os.getenv("BATCH_PROJECT", "your-project")
        self.region = os.getenv("BATCH_REGION", "europe-west3")
        name = os.getenv("BATCH_BUCKETS", f"{self.project}-ai4i")
        self.raw, self.processed, self.curated = (f"{name}-{zone}" for zone in ("raw", "processed", "curated"))

    def _spark(self, name, job, source, target):
        from airflow.providers.google.cloud.operators.dataproc import DataprocCreateBatchOperator
        return DataprocCreateBatchOperator(
            task_id=name, project_id=self.project, region=self.region,
            batch_id="ai4i-" + name + "-{{ ts_nodash | lower }}-{{ ti.try_number }}",       # a new name for every try
            batch={"pyspark_batch": {"main_python_file_uri": f"gs://{self.processed}/code/{job}", "args": [source, target]}},
            execution_timeout=timedelta(minutes=30))

    def _query(self, name, query):
        from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
        return BigQueryInsertJobOperator(
            task_id=name, project_id=self.project, location=self.region,
            configuration={"query": {"query": query, "useLegacySql": False, "maximumBytesBilled": str(2 * 10**9)}})

    def check_source(self):
        def work():
            from airflow.providers.google.cloud.hooks.gcs import GCSHook
            blob = GCSHook().get_conn().bucket(self.raw).blob("ai4i2020.csv")
            check_header(blob.download_as_bytes(end=2000).decode("utf-8", "ignore").splitlines()[0])
        return PythonOperator(task_id="check_source", python_callable=work, **ONCE)

    def clean(self):
        return self._spark("clean", "transform.py", f"gs://{self.raw}/ai4i2020.csv", f"gs://{self.processed}/warehouse")

    def enrich(self):
        return self._spark("enrich", "enrich.py", f"gs://{self.processed}/warehouse", f"gs://{self.curated}/warehouse")

    def load_staging(self):
        from airflow.providers.google.cloud.transfers.gcs_to_bigquery import GCSToBigQueryOperator
        return GCSToBigQueryOperator(
            task_id="load_staging", bucket=self.curated, source_objects=["warehouse/fact_machine_cycle/*.parquet"],
            destination_project_dataset_table=f"{self.project}.{STAGE}", source_format="PARQUET", autodetect=False,
            write_disposition="WRITE_TRUNCATE", project_id=self.project, location=self.region)

    def merge(self):
        return self._query("merge", MERGE)

    def check(self, name, checks):
        """BigQuery stops with the name of the first check that finds bad rows."""
        lines = [f"ASSERT ({query}) = 0 AS '{text}';" for text, query in checks.items()]
        task = self._query(name, "\n".join(lines))
        task.retries = 0
        return task
