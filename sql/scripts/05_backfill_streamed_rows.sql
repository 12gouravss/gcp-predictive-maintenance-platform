UPDATE ai4i_warehouse.fact_machine_cycle
SET cycle_ts   = event_ts,
    cycle_date = DATE(event_ts, 'Europe/Berlin'),
    shift      = CASE
                   WHEN EXTRACT(HOUR FROM DATETIME(event_ts, 'Europe/Berlin')) BETWEEN 6 AND 13  THEN 'MORNING'
                   WHEN EXTRACT(HOUR FROM DATETIME(event_ts, 'Europe/Berlin')) BETWEEN 14 AND 21 THEN 'AFTERNOON'
                   ELSE 'NIGHT' END,
    machine_id = CONCAT('MC-', product_type, LPAD(CAST(
                   MOD(ABS(FARM_FINGERPRINT(event_id)),
                       CASE product_type WHEN 'L' THEN 30 WHEN 'M' THEN 15 ELSE 5 END) + 1
                   AS STRING), 2, '0'))
WHERE event_id IS NOT NULL AND machine_id IS NULL
