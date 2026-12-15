# Payment Settlement Reconciliation Platform

**An end-to-end fintech data engineering project for reliable payment reconciliation.**

[![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![DuckDB](https://img.shields.io/badge/DuckDB-1.4.3-FFF000?logo=duckdb&logoColor=black)](https://duckdb.org/)

Reconcile external payment processor settlements with internal ledger postings. The platform ingests versioned JSONL deliveries into an auditable bronze/silver/gold warehouse, detects discrepancies, and incrementally recalculates affected transactions as corrections arrive.

This is an independent portfolio simulation using reproducible synthetic transactions, not a deployed banking system. No credentials, card data, cloud account or paid services are required.

## Results from a reproducible local run

| Metric | Initial delivery | Correction delivery |
|---|---:|---:|
| Input records | 10,004 | 1,250 |
| Accepted events | 9,751 | 1,250 |
| Duplicate events removed | 250 | 0 |
| Rejected rows quarantined | 3 | 0 |
| Reconciled transaction IDs refreshed | 5,001 | 1,000 |
| Current exceptions | 751 | 251 |
| Matched transactions | 4,250 | 4,500 |

The demo resolves **500 of 751 initial exceptions (66.6%)** through late ledger postings and corrected amounts. Some matched transactions are subsequently reversed and voided, so active transaction counts change. The 251 remaining exceptions are intentional currency discrepancies and one orphan ledger posting. Replaying the correction files loads zero rows, updates zero transactions, and preserves the Gold table exactly.

See the actual recorded [run evidence](examples/demo-results.json), including row conservation, replay outcome and elapsed time. Performance is environment-specific, not a distributed production benchmark.

## Architecture

```mermaid
flowchart LR
    P["Processor JSONL"] --> B["Bronze<br/>Raw lines + SHA-256 manifest"]
    L["Ledger JSONL"] --> B
    B --> D{"Contract + identity checks"}
    D -->|"Invalid / conflicting"| Q["Quarantine<br/>Reason + provenance"]
    D -->|"Valid unique event"| S["Silver<br/>Immutable versioned events"]
    D -->|"Exact duplicate"| X["Duplicate count"]
    S --> I["Impacted transaction IDs"]
    I --> R["Latest source versions<br/>Full outer reconciliation"]
    R --> G["Gold<br/>Transaction-level reconciliation"]
    G --> E["Exception queue"]
    G --> C["Native-currency daily controls"]
    B -.-> A["Ops<br/>Run audit + rollback gate"]
    Q -.-> A
    G -.-> A
```

## Engineering decisions

| Requirement | Implementation |
|---|---|
| Retry safety | File-level SHA-256 manifest + event identity/version constraints |
| Late arrivals | Source version determines current status; old arrivals cannot regress state |
| Incremental processing | Rebuild only impacted transaction IDs in one warehouse transaction |
| Financial accuracy | Integer minor units; independent accounting-date/currency totals; no implicit FX |
| Reconciliation | Full outer join across latest source states, explicit exception taxonomy |
| Data quality | Strict schema and value checks, quarantines, row conservation, configurable reject gate |
| Reliability | Bronze, silver, gold and successful audit commit together; failed runs roll back |
| Auditability | Trace curated events and exceptions to exact file and raw line |
| Delivery | CLI, Dockerfile, GitHub Actions workflow and integration tests |

## Quick start

Python 3.11+ and pip are sufficient.

```bash
git clone https://github.com/divin-di/DATA-ENGINEER-P2.git
cd DATA-ENGINEER-P2
python -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\activate
python -m pip install -r requirements.txt
python -m unittest discover -s tests -v
python -m recon.demo --count 5000
```

To inspect a persistent warehouse step-by-step:

```bash
python -m recon.cli generate --count 5000
python -m recon.cli run --inbox build/inbox/initial
python -m recon.cli report --view status
python -m recon.cli run --inbox build/inbox/corrections
python -m recon.cli report --view totals
python -m recon.cli report --view exceptions
python -m recon.cli report --view quarantine
python -m recon.cli report --view runs

# Replay: manifest skips both files; gold remains unchanged.
python -m recon.cli run --inbox build/inbox/corrections
```

The default database is `build/platform.duckdb`. For a fresh run use another path with `--db`. The generator uses a fixed seed and outputs only synthetic records. It should not be run in an existing production source directory.

Optional container (bind mount keeps generated data):

```bash
docker build -t payment-recon .
mkdir -p build
docker run --rm -v "$PWD/build:/app/build" payment-recon generate --count 5000
docker run --rm -v "$PWD/build:/app/build" payment-recon run --inbox build/inbox/initial
```

## Repository structure

```text
recon/
  cli.py          # Generate, load, report commands
  contracts.py    # Schema, value validation and normalized event hash
  generate.py     # Deterministic source deliveries / injected anomalies
  pipeline.py     # Transactional loader, deduplication and observability
  demo.py         # Automated before/after/replay benchmark
sql/
  schema.sql      # Bronze, silver, gold, ops relations and control views
  reconcile.sql   # Incremental windowing and full outer join
  analysis.sql    # Exception queue, SLA, variance, audit and lineage queries
tests/
  test_pipeline.py
docs/
  architecture.md
  data-contract.md
  runbook.md
examples/
  demo-results.json
.github/workflows/ci.yml
```

## Investigate an exception

```sql
SELECT transaction_id, reconciliation_status,
       expected_currency, expected_minor,
       observed_currency, observed_minor
FROM gold.exceptions
ORDER BY business_date, transaction_id;
```

Query the warehouse with Python and DuckDB or a SQL client capable of reading DuckDB files. The [analyst query pack](sql/analysis.sql) includes cumulative native-currency control totals and raw-event drill-through.

## Testing and design documentation

- [Data contract and model](docs/data-contract.md): field rules, relation grain and exception taxonomy.
- [Architecture and Azure evolution](docs/architecture.md): local guarantees, limitations and how to migrate to ADLS, Databricks / Delta Lake, Unity Catalog and Azure Monitor.
- [Operational runbook](docs/runbook.md): troubleshooting, upstream corrections and safe retries.

The local integration suite tests exact and semantic duplicate handling, invalid schemas, all discrepancy classifications, late version ordering, reversals, file failure rollback, rejection thresholds and incremental state preservation. The CI configuration runs the suite on Python 3.11 and 3.12.

## Scope and next steps

The implemented system is batch-oriented and uses one writer; DuckDB is chosen for repeatable, low-cost evaluation. Azure migration is a documented architecture proposal, not a deployed integration. Additional production work would include distributed ingestion/checkpoints, PII controls, multiple ledger entries per settlement, close snapshots and automated SLA alerts.
