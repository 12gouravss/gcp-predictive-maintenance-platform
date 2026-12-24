ALTER TABLE ai4i_warehouse.fact_machine_cycle
  ADD COLUMN IF NOT EXISTS event_id STRING,
  ADD COLUMN IF NOT EXISTS event_ts TIMESTAMP
