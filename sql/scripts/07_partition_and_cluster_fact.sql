-- Step 1: copy the current fact table
CREATE OR REPLACE TABLE ai4i_warehouse.fact_machine_cycle_unpartitioned AS
SELECT * FROM ai4i_warehouse.fact_machine_cycle
;

-- Step 2: recreate it partitioned by cycle_date and clustered
-- (the original table was dropped between these two steps)
CREATE TABLE ai4i_warehouse.fact_machine_cycle
PARTITION BY cycle_date
CLUSTER BY machine_id, product_type, risk_level, shift
OPTIONS (description = "One row per machine cycle. Partitioned by cycle_date (Berlin date), clustered by machine_id, product_type, risk_level, shift. Batch rows: event_id NULL (MERGE); streamed rows: event_id set.")
AS SELECT * FROM ai4i_warehouse.fact_machine_cycle_unpartitioned
;
