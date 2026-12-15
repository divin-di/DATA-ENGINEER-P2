-- Incremental replacement, restricted to transaction IDs touched in this run.
DELETE FROM gold.reconciliation
WHERE transaction_id IN (SELECT transaction_id FROM impacted);

INSERT INTO gold.reconciliation
WITH latest AS (
    SELECT * EXCLUDE (rn) FROM (
        SELECT e.*, ROW_NUMBER() OVER (
            PARTITION BY source, e.transaction_id ORDER BY event_version DESC
        ) AS rn
        FROM silver.events e JOIN impacted i USING (transaction_id)
    ) WHERE rn = 1
), p AS (
    SELECT * FROM latest WHERE source = 'processor'
), l AS (
    SELECT * FROM latest WHERE source = 'ledger'
), joined AS (
    SELECT COALESCE(p.transaction_id, l.transaction_id) AS transaction_id,
           COALESCE(p.business_date, l.business_date) AS business_date,
           p.business_date AS processor_business_date, l.business_date AS ledger_business_date,
           p.event_version AS processor_version, l.event_version AS ledger_version,
           p.status AS processor_status, l.status AS ledger_status,
           CASE WHEN p.status = 'SETTLED' THEN p.currency END AS expected_currency,
           CASE WHEN l.status = 'POSTED' THEN l.currency END AS observed_currency,
           CASE WHEN p.status = 'SETTLED' THEN p.amount_minor END AS expected_minor,
           CASE WHEN l.status = 'POSTED' THEN l.amount_minor END AS observed_minor
    FROM p FULL OUTER JOIN l USING (transaction_id)
)
SELECT *, CASE WHEN expected_currency = observed_currency
               THEN observed_minor - expected_minor END AS discrepancy_minor,
    CASE
        WHEN expected_minor IS NULL AND processor_status IS NULL THEN 'ORPHAN_LEDGER'
        WHEN expected_minor IS NULL THEN 'UNEXPECTED_LEDGER'
        WHEN observed_minor IS NULL THEN 'MISSING_LEDGER'
        WHEN expected_currency <> observed_currency THEN 'CURRENCY_MISMATCH'
        WHEN expected_minor <> observed_minor THEN 'AMOUNT_MISMATCH'
        WHEN processor_business_date <> ledger_business_date THEN 'DATE_MISMATCH'
        ELSE 'MATCHED'
    END AS reconciliation_status,
    ? AS updated_run_id
FROM joined
WHERE expected_minor IS NOT NULL OR observed_minor IS NOT NULL;
