"""Strict, deterministic JSONL contract; amounts use integer minor units."""
from __future__ import annotations
import hashlib
import json
from datetime import date, datetime, timezone
from typing import Any

FIELDS = {
    "event_id", "transaction_id", "event_version", "event_timestamp",
    "business_date", "amount_minor", "currency", "status",
}
STATUSES = {"processor": {"AUTHORIZED", "SETTLED", "REVERSED"},
            "ledger": {"POSTED", "VOIDED"}}
CURRENCIES = {"USD", "EUR", "GBP"}


class ContractError(ValueError):
    """Input row is unsafe to load into the curated event store."""


def _unique_object(pairs: list[tuple[str, Any]]) -> dict:
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise ContractError("DUPLICATE_JSON_KEY")
        obj[key] = value
    return obj


def parse(payload: str, source: str) -> tuple:
    try:
        row = json.loads(payload, object_pairs_hook=_unique_object)
    except json.JSONDecodeError as exc:
        raise ContractError("INVALID_JSON") from exc
    if not isinstance(row, dict) or set(row) != FIELDS:
        raise ContractError("SCHEMA_MISMATCH")
    for key in ("event_id", "transaction_id"):
        if not isinstance(row[key], str) or not row[key].strip() or len(row[key]) > 128:
            raise ContractError("INVALID_IDENTIFIER")
    if type(row["event_version"]) is not int or not 1 <= row["event_version"] <= 2**31-1:
        raise ContractError("INVALID_VERSION")
    if type(row["amount_minor"]) is not int or not 1 <= row["amount_minor"] <= 10**12:
        raise ContractError("INVALID_AMOUNT")
    if not isinstance(row["currency"], str) or row["currency"] not in CURRENCIES:
        raise ContractError("INVALID_CURRENCY")
    if not isinstance(row["status"], str) or row["status"] not in STATUSES[source]:
        raise ContractError("INVALID_STATUS")
    try:
        timestamp = datetime.fromisoformat(row["event_timestamp"])
        if timestamp.tzinfo is None:
            raise ValueError("missing timezone")
        timestamp = timestamp.astimezone(timezone.utc)
        business_date = date.fromisoformat(row["business_date"])
    except (ValueError, TypeError, OverflowError) as exc:
        raise ContractError("INVALID_DATE_OR_TIMESTAMP") from exc
    # Normalize timezone and date representation before calculating identity.
    row["event_timestamp"] = timestamp.isoformat()
    row["business_date"] = business_date.isoformat()
    digest = hashlib.sha256(json.dumps(row, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return (source, row["event_id"], row["transaction_id"], row["event_version"],
            timestamp, business_date, row["amount_minor"], row["currency"],
            row["status"], digest)
