# Operator runbook

| Signal | Investigation | Recovery |
|---|---|---|
| FAILED run | Inspect `ops.runs.error`; check input path, encoding and threshold | Fix delivery or process/configuration; rerun same files. Failed manifest and state were rolled back. |
| Rejected rows > 0 | Group `ops.quarantine` by reason/source; drill to file and line | Request corrected source version or correct malformed file. Never edit curated history. |
| MISSING_LEDGER spike | Check delivery manifest for ledger file and recent runs; compare day/currency totals | Obtain missing delivery; late posting will automatically reconcile. |
| AMOUNT/CURRENCY/DATE mismatch | Inspect both source legs and raw provenance | Verify with upstream owner; ingest authoritative higher source version. |
| UNEXPECTED_LEDGER | Review processor reversal / authorization and ledger version | Obtain correct void/correction, then rerun. |
| Files skipped | Compare source SHA-256 in bronze manifest | Expected for exact replays; verify delivery if content was supposed to change. |
| RUNNING after process crash | Confirm no process is still running; inspect durable run and manifest | Mark stale run failed through an operator-approved recovery procedure; re-run files. |

## Operational queries

`python -m recon.cli report --view runs` displays audit status.

`python -m recon.cli report --view quarantine` groups retained bad rows.

`python -m recon.cli report --view exceptions` previews up to 100 current exceptions.

`python -m recon.cli report --view totals` gives currency-native expected, observed and variance values (minor units).

For financial close, run all SQL in `sql/analysis.sql`, compare totals to source system control reports and retain a separately governed snapshot. The demo represents **current** state, not an immutable period-close ledger.

A threshold-aborted run preserves its failure record but rolls back quarantine rows along with all other batch data. Keep the source file for triage. No automatic alerting or process supervisor is deployed.
