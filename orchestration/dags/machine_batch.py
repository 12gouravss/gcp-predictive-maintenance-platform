"""
The batch path as an Airflow DAG:

    check_source -> clean -> enrich -> load_staging -> check_staging -> merge -> check_warehouse

New data only reaches the fact table after it passed the checks in the staging table.
Airflow variable or environment `BATCH_TARGET`:
    local   Spark on this computer, DuckDB as the warehouse, folders instead of buckets (default)
    gcp     Dataproc Serverless, BigQuery and Cloud Storage
"""
import os
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow.sdk import DAG

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import steps  # noqa: E402

TARGET = os.getenv("BATCH_TARGET", "local")

with DAG(
    dag_id="machine_batch",
    description="Raw machine readings to the BigQuery warehouse",
    schedule="0 6 * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,                      # the jobs always read the whole file, so missed days need no extra run
    max_active_runs=1,                  # two runs would write to the same staging table
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2), "execution_timeout": timedelta(minutes=30)},
    tags=["batch", TARGET],
    doc_md=__doc__,
) as dag:
    make = steps.GcpSteps() if TARGET == "gcp" else steps.LocalSteps()
    (make.check_source() >> make.clean() >> make.enrich() >> make.load_staging()
     >> make.check("check_staging", steps.STAGING_CHECKS) >> make.merge() >> make.check("check_warehouse", steps.WAREHOUSE_CHECKS))
