SELECT label_issue, failure_mode_code, COUNT(*) AS cycles
FROM ai4i_warehouse.fact_machine_cycle
WHERE label_issue IS NOT NULL
GROUP BY label_issue, failure_mode_code
ORDER BY cycles DESC
