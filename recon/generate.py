"""Reproducible synthetic payment and ledger deliveries; no personal data."""
from __future__ import annotations

import json
import random
from datetime import date, timedelta
from pathlib import Path


def event(source, txn, version, amount, currency, status, day):
    return {
        "event_id": f"{source}-{txn}-{version}",
        "transaction_id": txn, "event_version": version,
        "event_timestamp": f"{day}T12:00:00Z", "business_date": str(day),
        "amount_minor": amount, "currency": currency, "status": status,
    }


def write_jsonl(path: Path, rows: list):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as out:
        for row in rows:
            out.write((row if isinstance(row, str) else json.dumps(row, sort_keys=True)) + "\n")


def generate(root: Path, count: int = 5000, seed: int = 42):
    if count < 20:
        raise ValueError("Generate at least 20 transactions")
    rng = random.Random(seed)
    processor, ledger, corrections_p, corrections_l = [], [], [], []
    for i in range(count):
        txn = f"TX{i:08d}"
        day = date(2025, 1, 1) + timedelta(days=i % 7)
        amount, currency = rng.randint(100, 250_000), rng.choice(["USD", "USD", "EUR", "GBP"])
        p = event("processor", txn, 2, amount, currency, "SETTLED", day)
        l = event("ledger", txn, 1, amount, currency, "POSTED", day)
        processor.append(p)
        mode = i % 20
        if mode == 0:  # missing posting; arrives later
            corrections_l.append(l)
        elif mode == 1:  # incorrect amount; corrected by newer ledger version
            ledger.append({**l, "amount_minor": amount + 17})
            corrections_l.append(event("ledger", txn, 2, amount, currency, "POSTED", day))
        elif mode == 2:  # deliberate currency mismatch
            ledger.append({**l, "currency": "EUR" if currency != "EUR" else "USD"})
        else:
            ledger.append(l)
        if mode == 3:  # late authorization must not replace settlement
            corrections_p.append(event("processor", txn, 1, amount, currency, "AUTHORIZED", day))
        elif mode == 4:  # reversal and corresponding ledger void
            corrections_p.append(event("processor", txn, 3, amount, currency, "REVERSED", day))
            corrections_l.append(event("ledger", txn, 2, amount, currency, "VOIDED", day))
        elif mode == 5:
            processor.append(dict(p))  # exact event duplicate in same file
    # Unmatched ledger, conflicting event identity, malformed and invalid data.
    day = date(2025, 1, 1)
    ledger.append(event("ledger", "ORPHAN-001", 1, 1234, "USD", "POSTED", day))
    processor.append({**processor[0], "amount_minor": 999})
    processor.extend(["{malformed", {**processor[0], "event_id": "INVALID", "amount_minor": -1}])
    # Separate batches enable reproducible before/after comparisons.
    for stage, p, l in (("initial", processor, ledger), ("corrections", corrections_p, corrections_l)):
        write_jsonl(root / stage / "processor" / "delivery.jsonl", p)
        write_jsonl(root / stage / "ledger" / "delivery.jsonl", l)
