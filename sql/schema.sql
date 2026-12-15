CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS ops;

CREATE TABLE IF NOT EXISTS ops.runs (
    run_id VARCHAR PRIMARY KEY,
    started_at TIMESTAMPTZ NOT NULL DEFAULT current_timestamp,
    finished_at TIMESTAMPTZ,
    status VARCHAR NOT NULL CHECK (status IN ('RUNNING', 'SUCCESS', 'FAILED')),
    files_loaded INTEGER DEFAULT 0,
    files_skipped INTEGER DEFAULT 0,
    input_rows BIGINT DEFAULT 0,
    accepted_rows BIGINT DEFAULT 0,
    duplicate_rows BIGINT DEFAULT 0,
    rejected_rows BIGINT DEFAULT 0,
    impacted_transactions BIGINT DEFAULT 0,
    error VARCHAR
);

CREATE TABLE IF NOT EXISTS bronze.files (
    file_id VARCHAR PRIMARY KEY,
    source VARCHAR NOT NULL CHECK (source IN ('processor', 'ledger')),
    file_name VARCHAR NOT NULL,
    sha256 VARCHAR NOT NULL,
    run_id VARCHAR NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT current_timestamp,
    UNIQUE (source, sha256)
);

CREATE TABLE IF NOT EXISTS bronze.raw_rows (
    file_id VARCHAR NOT NULL,
    line_number BIGINT NOT NULL,
    payload VARCHAR NOT NULL,
    PRIMARY KEY (file_id, line_number)
);

CREATE TABLE IF NOT EXISTS ops.quarantine (
    file_id VARCHAR NOT NULL,
    line_number BIGINT NOT NULL,
    run_id VARCHAR NOT NULL,
    source VARCHAR NOT NULL,
    reason VARCHAR NOT NULL,
    payload VARCHAR NOT NULL,
    PRIMARY KEY (file_id, line_number)
);

-- Both sources deliver immutable, versioned snapshots of a transaction.
-- Version is authoritative; event_timestamp supports lineage and analytics.
CREATE TABLE IF NOT EXISTS silver.events (
    source VARCHAR NOT NULL,
    event_id VARCHAR NOT NULL,
    transaction_id VARCHAR NOT NULL,
    event_version INTEGER NOT NULL CHECK (event_version > 0),
    event_timestamp TIMESTAMPTZ NOT NULL,
    business_date DATE NOT NULL,
    amount_minor BIGINT NOT NULL CHECK (amount_minor > 0),
    currency VARCHAR NOT NULL CHECK (currency IN ('USD', 'EUR', 'GBP')),
    status VARCHAR NOT NULL,
    payload_hash VARCHAR NOT NULL,
    file_id VARCHAR NOT NULL,
    line_number BIGINT NOT NULL,
    PRIMARY KEY (source, event_id),
    UNIQUE (source, transaction_id, event_version)
);

CREATE OR REPLACE VIEW silver.current_events AS
SELECT * EXCLUDE (rn) FROM (
    SELECT *, ROW_NUMBER() OVER (
        PARTITION BY source, transaction_id ORDER BY event_version DESC
    ) AS rn
    FROM silver.events
) WHERE rn = 1;

CREATE TABLE IF NOT EXISTS gold.reconciliation (
    transaction_id VARCHAR PRIMARY KEY,
    business_date DATE NOT NULL,
    processor_business_date DATE,
    ledger_business_date DATE,
    processor_version INTEGER,
    ledger_version INTEGER,
    processor_status VARCHAR,
    ledger_status VARCHAR,
    expected_currency VARCHAR,
    observed_currency VARCHAR,
    expected_minor BIGINT,
    observed_minor BIGINT,
    discrepancy_minor BIGINT,
    reconciliation_status VARCHAR NOT NULL,
    updated_run_id VARCHAR NOT NULL
);

CREATE OR REPLACE VIEW gold.exceptions AS
SELECT * FROM gold.reconciliation WHERE reconciliation_status <> 'MATCHED';

CREATE OR REPLACE VIEW gold.daily_status AS
SELECT business_date, reconciliation_status, COUNT(*) AS transaction_count
FROM gold.reconciliation GROUP BY 1, 2;

-- Never net money across currencies. An FX mismatch contributes to both
-- currency-specific sides; no implied exchange rate.
CREATE OR REPLACE VIEW gold.daily_control_totals AS
WITH legs AS (
    SELECT processor_business_date AS business_date, expected_currency AS currency, expected_minor AS expected,
           0::BIGINT AS observed
    FROM gold.reconciliation WHERE expected_minor IS NOT NULL
    UNION ALL
    SELECT ledger_business_date AS business_date, observed_currency, 0::BIGINT, observed_minor
    FROM gold.reconciliation WHERE observed_minor IS NOT NULL
)
SELECT business_date, currency, SUM(expected) AS expected_minor,
       SUM(observed) AS observed_minor, SUM(observed)-SUM(expected) AS net_variance_minor
FROM legs GROUP BY 1, 2;
