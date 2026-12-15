# Design notes

## Why this exists

Payments may settle on a processor before appearing in the internal ledger. Analysts need both the missing or mismatched legs and an independently reproducible audit trail. An overnight batch must tolerate replays, partial failures and out-of-order corrections without overstating money.

## Architecture and guarantees

- **Bronze:** SHA-256 delivery manifest and original JSONL text with line-level provenance. Failed runs do not advance the manifest.
- **Silver:** strict contract, immutable versioned snapshots, uniqueness constraints and deterministic first-accepted conflict handling. Use source version, not file timestamp, for current state.
- **Gold:** rebuild only IDs changed in the committed delivery; window functions and a full outer join preserve missing sides. Reversals and voids remove rows when neither leg is active.
- **Operations:** row conservation, quarantines, configurable rejection gate, run-level audit, atomic transaction and replay-safe watermark substitute.
- **Privacy:** synthetic identifiers only; credentials are not needed. Monetary values are integer minor units grouped by currency.

The ingestion interface is a directory of immutable JSONL deliveries. File discovery is deterministic; file content is read once. Within a delivery, processor files are processed before ledger files; rows are adjudicated in source file order. Tests verify rollback, replay safety and late updates.

## Deployment evolution (design, not deployed)

| Local component | Azure enterprise equivalent |
|---|---|
| JSONL inbox | ADLS Gen2 landing containers, immutable object versioning |
| DuckDB bronze and silver | Databricks Delta Lake tables, Auto Loader / checkpoint |
| Source versions + unique keys | Staging + deterministic Delta MERGE with matched conflict routing |
| Impacted IDs + SQL mart | Databricks Jobs / Spark SQL incremental MERGE; cluster sizing by load |
| Run audit / controls | Job system tables + Azure Monitor / alert action groups |
| Local contract and tests | CI + staging data quality expectations, reconciliation checks |
| Filesystem + DB | Storage managed identity, Key Vault as needed, Unity Catalog grants |

For a distributed migration, use independently versioned source checkpoints and idempotent table writes: multi-table atomic transactions cannot be assumed. Publish results through a committed run manifest after validations; readers should consume only published run versions. Keep raw objects in governed storage with retention and replay policies. For production PII and PCI scope, tokenize identifiers upstream, restrict/monitor access and avoid storing payment card data.

## Limitations / next steps

DuckDB is an embedded, single-writer analytic warehouse. The prototype holds one delivery's decoded rows in memory, and recomputes current state for impacted IDs; it is not a streaming or distributed benchmark. It supports one posting per transaction and three currencies; no fees, partial settlement, FX rates or ledger double-entry balance. A real implementation needs precise GL semantics, event-time SLA and calendar handling, access management, retention, recovery objectives, and a concurrency strategy. No banking client data, cloud deployment or performance claims are implied.
