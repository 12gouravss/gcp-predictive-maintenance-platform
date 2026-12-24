MERGE `group-9-industrial-maintenance.ai4i_warehouse.daily_machine_summary` T
USING (
  SELECT
    CURRENT_DATE('Europe/Berlin')                                AS summary_date,
    COUNT(*)                                                     AS total_cycles,
    SUM(is_failure)                                              AS total_failures,
    ROUND(100 * AVG(is_failure), 2)                              AS failure_rate_pct,
    COUNTIF(risk_level = 'HIGH')                                 AS high_risk_cycles,
    SUM(is_anomaly)                                              AS anomalies,
    COUNTIF(event_id IS NOT NULL)                                AS streamed_events_total,
    COUNTIF(event_ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR))     AS events_last_24h,
    COUNTIF(event_ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)
            AND is_failure = 1)                                  AS failures_last_24h,
    COUNTIF(event_ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)
            AND risk_level = 'HIGH')                             AS high_risk_last_24h,
    CURRENT_TIMESTAMP()                                          AS computed_at
  FROM `group-9-industrial-maintenance.ai4i_warehouse.fact_machine_cycle`
) S
ON T.summary_date = S.summary_date
WHEN MATCHED THEN UPDATE SET
  total_cycles = S.total_cycles, total_failures = S.total_failures,
  failure_rate_pct = S.failure_rate_pct, high_risk_cycles = S.high_risk_cycles,
  anomalies = S.anomalies, streamed_events_total = S.streamed_events_total,
  events_last_24h = S.events_last_24h, failures_last_24h = S.failures_last_24h,
  high_risk_last_24h = S.high_risk_last_24h, computed_at = S.computed_at
WHEN NOT MATCHED THEN INSERT ROW
