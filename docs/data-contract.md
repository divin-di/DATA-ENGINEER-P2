# Source contracts & warehouse grain

All input is synthetic. Each newline-delimited JSON record is a complete snapshot of one transaction at a source-specific version. There is at most one logical posting per transaction in this simulation; split settlement and fees are intentionally excluded. UTC timestamps require explicit offsets.

| Field | Type | Rule |
|---|---|---|
| event_id | string | Unique per source, nonblank, max 128 characters |
| transaction_id | string | Shared reconciliation key, nonblank, max 128 |
| event_version | integer | Positive, monotonically assigned by source (delivery may be out of order) |
| event_timestamp | ISO timestamp | Required offset; normalized to UTC |
| business_date | ISO date | Source accounting date, not ingestion date |
| amount_minor | integer | Positive, up to 10^12; no floating-point math |
| currency | enum | USD, EUR, GBP; all use 2 decimal places |
| status | enum | Processor: AUTHORIZED / SETTLED / REVERSED; ledger: POSTED / VOIDED |

Example processor settlement:

```json
{"event_id":"processor-TX0001-2","transaction_id":"TX0001","event_version":2,"event_timestamp":"2025-01-01T12:00:00Z","business_date":"2025-01-01","amount_minor":12599,"currency":"USD","status":"SETTLED"}
```

## Classification

| Status | Condition |
|---|---|
| MATCHED | Active settlement and posting agree on amount, currency, accounting date |
| MISSING_LEDGER | Settlement without active posting |
| ORPHAN_LEDGER | Active posting without any processor event |
| UNEXPECTED_LEDGER | Active posting while processor latest state is not SETTLED |
| CURRENCY_MISMATCH | Settlement and posting have different currencies |
| AMOUNT_MISMATCH | Same currency, different minor-unit amounts |
| DATE_MISMATCH | Same currency and amount, differing accounting dates |

When multiple mismatches occur the classification uses the order in the SQL CASE. The mart retains both legs for drill-down. Non-settled payments without active postings are excluded. Report date is processor date if present, otherwise ledger date; financial control totals independently use each leg's native accounting date and currency.

## Relations

| Relation | Grain / key |
|---|---|
| ops.runs | Run UUID |
| bronze.files | Source + SHA-256 of complete delivered bytes |
| bronze.raw_rows | File ID + one-based line number |
| ops.quarantine | File ID + line number |
| silver.events | Source + event ID; unique source + transaction + version |
| silver.current_events | Source + transaction |
| gold.reconciliation | Transaction with at least one active financial leg |
| gold.daily_status | Reporting date + classification |
| gold.daily_control_totals | Native accounting date + currency |

A same-byte delivery is skipped, even under a different filename. A semantically identical event (normalized timestamp and date, same identity) is deduplicated across files. Conflicting event ID or version is quarantined; first accepted record wins and an operator must resolve a conflict via an authoritative new version. Business rules do not infer transaction state from arrivals or timestamps. Unknown fields are quarantined to make schema drift visible.
