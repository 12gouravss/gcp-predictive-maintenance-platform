CREATE TABLE IF NOT EXISTS ai4i_warehouse.daily_machine_summary (
  summary_date DATE NOT NULL, total_cycles INT64, total_failures INT64, failure_rate_pct FLOAT64,
  high_risk_cycles INT64, anomalies INT64, streamed_events_total INT64, events_last_24h INT64,
  failures_last_24h INT64, high_risk_last_24h INT64, computed_at TIMESTAMP
)
