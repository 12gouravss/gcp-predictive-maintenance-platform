# Industrial Predictive Maintenance on Google Cloud

A cloud data platform that turns machine sensor data into early warnings for maintenance teams.
Built on Google Cloud as a group project for the course *Cloud Computing and Data Architectures*
at SRH University Heidelberg (Group 9, December 2026).

**Live dashboard:** https://gcp-predictive-maintenance-platform-8njlzcvaaohugblz6jsgfp.streamlit.app/

**Result:** a rule-based risk level flags **10% of machining cycles, which contain 90% of all failures**
(322 of 357), so maintenance can inspect a short daily list instead of every machine.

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

## Repository structure

| Folder | Contents |
|---|---|
| `batch/` | PySpark jobs `transform.py` and `enrich.py` (Dataproc Serverless) |
| `consumer/` | Cloud Run service: `/events`, `/summary`, `/generate`; shared rules in `ai4i_rules.py` |
| `dashboard/` | Streamlit app: `app.py` (pages), `data.py` (queries), `theme.py` (style) |
| `sql/scripts/` | Warehouse DDL, backfill, incremental `MERGE`, partitioning, daily summary |
| `sql/views/` | Analytical and dashboard views |
| `sql/schemas/` | Table schemas exported from BigQuery |
| `infra/` | Exported configuration of Pub/Sub, Cloud Run, Cloud Scheduler and service accounts |
| `demo/` | Self-contained copy of the dashboard on a warehouse snapshot (DuckDB + Parquet), for hosting without GCP |
| `docs/` | Architecture diagram and screenshots |

## Team

| Member | Area |
|---|---|
| Pramod Kumar Shivanna | Cloud platform, PySpark processing, streaming path, partitioning |
| Anuj Milind Kamble | Business analysis, analysis queries, generator and daily summary automation, architecture |
| **Gourav Sathegala Somanna** | **Data warehouse (star schema, incremental MERGE loading), security (service accounts, OIDC, read-only dashboard identity) and data quality (synthetic-data integrity test, warehouse validation checks)** |
| Akash Mamilla | Dashboard, cost monitoring, documentation |

## Dataset

[AI4I 2020 Predictive Maintenance Dataset](https://archive.ics.uci.edu/dataset/601/ai4i+2020+predictive+maintenance+dataset),
UCI Machine Learning Repository, licensed CC BY 4.0. The dataset itself is synthetic and models a real milling process.

