-- 1. Reconciliation exception queue; never present mixed-currency sums.
SELECT transaction_id, business_date, reconciliation_status,
       expected_currency, expected_minor, observed_currency, observed_minor,
       discrepancy_minor
FROM gold.exceptions
ORDER BY business_date, reconciliation_status, transaction_id;

-- 2. Operational SLA: daily transaction counts plus exception rate by day.
SELECT business_date,
       COUNT(*) AS total_transactions,
       COUNT(*) FILTER (WHERE reconciliation_status <> 'MATCHED') AS exceptions,
       ROUND(100.0 * COUNT(*) FILTER (WHERE reconciliation_status <> 'MATCHED')
             / NULLIF(COUNT(*), 0), 2) AS exception_pct
FROM gold.reconciliation
GROUP BY business_date
ORDER BY business_date;

-- 3. Daily native-currency totals with a cumulative settlement variance.
SELECT *, SUM(net_variance_minor) OVER (
    PARTITION BY currency ORDER BY business_date
    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
) AS cumulative_variance_minor
FROM gold.daily_control_totals
ORDER BY currency, business_date;

-- 4. Ingestion observability: a successful file replay has zero input rows.
SELECT run_id, started_at, status, files_loaded, files_skipped, input_rows,
       accepted_rows, duplicate_rows, rejected_rows,
       ROUND(100.0 * rejected_rows / NULLIF(input_rows, 0), 2) AS reject_pct,
       impacted_transactions, date_diff('millisecond', started_at, finished_at) AS runtime_ms,
       error
FROM ops.runs
ORDER BY started_at DESC;

-- 5. Drill from an exception to every source event and its raw payload.
SELECT g.transaction_id, g.reconciliation_status, e.source, e.event_version,
       e.status, e.event_timestamp, f.file_name, f.sha256, r.line_number, r.payload
FROM gold.exceptions g
JOIN silver.events e USING (transaction_id)
JOIN bronze.files f USING (file_id)
JOIN bronze.raw_rows r ON r.file_id=e.file_id AND r.line_number=e.line_number
ORDER BY g.transaction_id, e.source, e.event_version;
