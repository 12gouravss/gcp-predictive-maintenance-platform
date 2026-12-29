# Industrial Predictive Maintenance on Google Cloud

[![Tests](https://github.com/12gouravss/gcp-predictive-maintenance-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/12gouravss/gcp-predictive-maintenance-platform/actions/workflows/ci.yml)

This platform takes the sensor data of machines and warns the maintenance team before something breaks.
Built on Google Cloud for the course *Cloud Computing and Data Architectures*
at SRH University Heidelberg (December 2026).

**Live dashboard:** https://gcp-predictive-maintenance-platform-8njlzcvaaohugblz6jsgfp.streamlit.app/

**Result:** the risk level marks **10% of the machining cycles, and 90% of all failures are in there**
(322 of 357). So maintenance can go through a short list every day and does not have to check every machine.

## Architecture

Four paths end in one BigQuery warehouse (project `group-9-industrial-maintenance`, region `europe-west3`):

| Path | Flow | Services |
|---|---|---|
| Batch | CSV → raw bucket → PySpark clean (`transform.py`) → processed bucket → PySpark enrich (`enrich.py`) → curated bucket → staging table → `MERGE` into fact table | Cloud Storage, Dataproc Serverless, BigQuery |
| Streaming | Event → Pub/Sub topic → push subscription → Cloud Run `/events` (validate, apply the same rules as batch) → streaming insert. Failed events go to a dead-letter topic after 5 attempts. | Pub/Sub, Cloud Run, BigQuery |
| Automation | Cloud Scheduler calls `/generate` every 10 minutes (new simulated cycle) and `/summary` daily at 08:00 (one KPI row per day) | Cloud Scheduler, Cloud Run |
| Serving | Streamlit + Plotly dashboard on Cloud Run, read-only identity, parameterised queries on `v_cycle_enriched` | Cloud Run, BigQuery |

Resource names follow the convention `group9-ai4i-<role>`.

## Data warehouse

Star schema in dataset `ai4i_warehouse`:

- **Fact:** `fact_machine_cycle`: one row per machine cycle. Partitioned by `cycle_date`, clustered by
  `machine_id, product_type, risk_level, shift`.
- **Dimensions:** `dim_product_type`, `dim_failure_mode`, `dim_wear_band`, `dim_machine`, `dim_date`.
- **Other tables:** `stg_fact_machine_cycle` (staging for batch loads), `daily_machine_summary` (daily KPIs).
- **Views:** `v_q1_tool_wear_risk`, `v_q2_early_warning`, `v_q3_failure_causes`, `v_finding_label_issues`,
  `v_cycle_enriched` (fact joined to all dimensions; the dashboard's only source).

**Batch and streaming share the fact table without overwriting each other.** Batch rows have `event_id = NULL`;
the batch `MERGE` only matches those rows (`sql/scripts/06_merge_fact_from_curated.sql`). Streamed rows carry
a UUID `event_id`, which is also used as BigQuery's insert ID to drop duplicate deliveries.

**Cost:** partitioning cut a 7-day query from 282.71 KB to 19.04 KB processed (−93%). Queries select only the
needed columns, results are cached for 60 s and each query is capped at 2 GB billed. Total project cost was under USD 5.

## Key findings (original sensor data, 357 failures after label correction)

- Failure rate is 2.4% below 150 min of tool wear and 15.3% at 200–249 min: replace tools before 200 min.
- HIGH-risk cycles: 10% of cycles, 90% of failures (32% failure rate vs 0.25% for LOW).
- Heat dissipation is the top failure cause (106 of 357), at low speed with a small temperature gap.
- Low-quality products fail most: L 4.1%, M 2.8%, H 2.5%.

Machine, line, shift and time values are synthetic (the source data has none) and exist only to enable
drill-down and time filters. An integrity test confirmed that none of the 130,000 original values changed.

## Batch path with Airflow

`orchestration/` runs the batch path as one Airflow DAG:

```
check_source → clean → enrich → load_staging → check_staging → merge → check_warehouse
```

- **Bad data stops before the fact table.** New rows go to the staging table first. Seven checks run there, for example that every
  cycle is there once and that the readings are possible. Only then the `MERGE` runs, and three more checks follow.
- **The same files, two places.** With `BATCH_TARGET=gcp` the steps use Dataproc Serverless, Cloud Storage and BigQuery. With `local`
  they use Spark and DuckDB on one computer. The Spark jobs, the `MERGE` and the checks are the same.
- **Failed steps are repeated twice, failed checks are not,** because wrong data stays wrong.

```bash
pip install -r orchestration/requirements.txt        # needs Python 3.12 and Java 17 or 21
python orchestration/sample.py orchestration/data    # a raw file and a warehouse with 9,000 of the 10,000 cycles
export AIRFLOW__CORE__DAGS_FOLDER=$PWD/orchestration/dags
airflow standalone                                   # then start the DAG "machine_batch" at http://localhost:8080
```

The test runs the whole DAG locally: the 1,000 missing cycles arrive, all 10,000 rows are equal to the real warehouse in every value
(except the loading time), a second run changes nothing, and the live row stays as it was. A missing column, half a file or a wrong
temperature unit stop the run, and the fact table stays the same.
The DAG was written later, and I have not run its cloud version yet. The first version was started by hand with `gcloud`.

## Tests

```bash
pip install -r requirements-dev.txt
python -m pytest -q
```

They run on every push, without a cloud account:

- **Batch and live data are judged the same way.** The rules exist twice, once in Spark and once in Python. All 10,000 batch
  rows go through the Python version, and every value must be equal to what Spark wrote.
- **The `MERGE` is safe.** The real SQL files run on a saved copy of the warehouse in DuckDB. Running the load twice changes
  nothing, a corrected row is updated, a new one is added, and live rows are never touched.
- **Bad events are refused.** Eight kinds of broken events must return an error, so Pub/Sub sends them to the dead-letter topic.
  The same event twice gives one row.
- **The main result still holds:** 322 of 357 failures are in the high-risk 10%.

DuckDB is not BigQuery, so partition costs and access rights are not tested here.

## Infrastructure as code

`terraform/` describes the whole platform: buckets, tables, views, topics, services, schedules and access rights.
Every service has its own account with only the rights it needs, and the schedules start paused.

```bash
cd terraform
terraform init
terraform test       # checks everything against a pretend Google Cloud, free
terraform plan -var project=YOUR_PROJECT -var consumer_image=... -var dashboard_image=...
```

The platform was first set up with `gcloud`. The Terraform files were written afterwards from the exported settings in `infra/`.
They pass `terraform validate` and `terraform test`, but have not been applied to a real project yet.
One difference: here the consumer has its own account, while the first version used the default one.

## Repository structure

| Folder | Contents |
|---|---|
| `batch/` | PySpark jobs `transform.py` and `enrich.py` (Dataproc Serverless) |
| `consumer/` | Cloud Run service: `/events`, `/summary`, `/generate`; shared rules in `ai4i_rules.py` |
| `dashboard/` | Streamlit app: `app.py` (pages), `data.py` (queries), `theme.py` (style) |
| `sql/scripts/` | Warehouse DDL, backfill, incremental `MERGE`, partitioning, daily summary |
| `sql/views/` | Analytical and dashboard views |
| `sql/schemas/` | Table schemas exported from BigQuery |
| `orchestration/` | Airflow DAG for the batch path, with a local version and tests |
| `terraform/` | The same platform as code, with a test |
| `tests/` | Tests for the rules, the service and the SQL |
| `infra/` | Exported configuration of Pub/Sub, Cloud Run, Cloud Scheduler and service accounts |
| `demo/` | Self-contained copy of the dashboard on a warehouse snapshot (DuckDB + Parquet), for hosting without GCP |
| `docs/` | Architecture diagram and screenshots |

## Dataset

[AI4I 2020 Predictive Maintenance Dataset](https://archive.ics.uci.edu/dataset/601/ai4i+2020+predictive+maintenance+dataset),
UCI Machine Learning Repository, licensed CC BY 4.0. The dataset itself is synthetic and models a real milling process.

