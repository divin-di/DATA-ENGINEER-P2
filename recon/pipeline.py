"""Transactional file ingestion, contract checks, and incremental SQL marts."""
from __future__ import annotations

import hashlib
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable

import duckdb

from .contracts import ContractError, parse

SQL_DIR = Path(__file__).resolve().parent.parent / "sql"
SOURCES = ("processor", "ledger")
METRICS = ("files_loaded", "files_skipped", "input_rows", "accepted_rows",
           "duplicate_rows", "rejected_rows", "impacted_transactions")


def open_database(path: str | Path) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(str(path))
    con.execute("SET TimeZone='UTC'")
    con.execute((SQL_DIR / "schema.sql").read_text())
    return con


def insert_rows(con, table: str, rows: list[tuple], width: int, chunk: int = 500):
    """Bound parameters, batched to avoid row-at-a-time database round trips."""
    placeholders = "(" + ",".join("?" for _ in range(width)) + ")"
    for start in range(0, len(rows), chunk):
        batch = rows[start:start + chunk]
        con.execute("INSERT INTO " + table + " VALUES " + ",".join([placeholders] * len(batch)),
                    [value for row in batch for value in row])


def discover(root: Path) -> list[tuple[str, Path]]:
    return [(source, path) for source in SOURCES
            for path in sorted((root / source).glob("*.jsonl")) if path.is_file()]


def load(con, files: Iterable[tuple[str, Path]], max_reject_rate: float = 1.0) -> dict:
    """All files in a run commit atomically; exact byte replays are skipped.

    File corrections must be new files / higher source versions, not overwrites.
    Single-writer execution is assumed. The manifest is content-addressed.
    """
    if not 0 <= max_reject_rate <= 1:
        raise ValueError("max_reject_rate must be between 0 and 1")
    files = list(files)
    if not files:
        raise ValueError("No JSONL files found")
    run_id = str(uuid.uuid4())
    stats = dict.fromkeys(METRICS, 0)
    con.execute("INSERT INTO ops.runs(run_id, status) VALUES (?, 'RUNNING')", [run_id])
    con.execute("BEGIN TRANSACTION")
    try:
        con.execute("CREATE OR REPLACE TEMP TABLE impacted(transaction_id VARCHAR PRIMARY KEY)")
        for source, path in files:
            if source not in SOURCES:
                raise ValueError(f"Unsupported source: {source}")
            raw = path.read_bytes()
            sha = hashlib.sha256(raw).hexdigest()
            file_id = f"{source}:{sha}"
            if con.execute("SELECT 1 FROM bronze.files WHERE file_id=?", [file_id]).fetchone():
                stats["files_skipped"] += 1
                continue
            lines = raw.decode("utf-8").splitlines()
            con.execute("INSERT INTO bronze.files(file_id,source,file_name,sha256,run_id) VALUES (?,?,?,?,?)",
                        [file_id, source, path.name, sha, run_id])
            stats["files_loaded"] += 1
            stats["input_rows"] += len(lines)
            bronze = [(file_id, idx, payload) for idx, payload in enumerate(lines, 1)]
            insert_rows(con, "bronze.raw_rows", bronze, 3)
            candidates, rejected = [], []
            for fid, idx, payload in bronze:
                try:
                    candidates.append((*parse(payload, source), fid, idx))
                except ContractError as exc:
                    rejected.append((fid, idx, run_id, source, str(exc), payload))
            # Only retrieve historical keys that this file is capable of colliding with.
            con.execute("""CREATE OR REPLACE TEMP TABLE incoming_keys(
                           source VARCHAR, event_id VARCHAR, transaction_id VARCHAR, event_version INTEGER)""")
            insert_rows(con, "incoming_keys", [row[:4] for row in candidates], 4)
            historical = con.execute("""
                SELECT DISTINCT s.source,s.event_id,s.transaction_id,s.event_version,s.payload_hash
                FROM silver.events s
                JOIN incoming_keys i ON s.source=i.source AND
                  (s.event_id=i.event_id OR
                    (s.transaction_id=i.transaction_id AND s.event_version=i.event_version))
            """).fetchall()
            by_id = {(s, e): h for s, e, t, v, h in historical}
            by_version = {(s, t, v): h for s, e, t, v, h in historical}
            accepted = []
            for row in candidates:
                s, e, t, v = row[:4]
                digest, fid, idx = row[-3:]
                id_hash = by_id.get((s, e))
                version_hash = by_version.get((s, t, v))
                if id_hash == digest and version_hash == digest:
                    stats["duplicate_rows"] += 1
                elif id_hash is not None or version_hash is not None:
                    reason = "EVENT_ID_CONFLICT" if id_hash is not None else "VERSION_CONFLICT"
                    rejected.append((fid, idx, run_id, source, reason, lines[idx-1]))
                else:
                    by_id[(s, e)] = by_version[(s, t, v)] = digest
                    accepted.append(row)
            insert_rows(con, "silver.events", accepted, 12)
            insert_rows(con, "ops.quarantine", rejected, 6)
            ids = sorted({row[2] for row in accepted})
            if ids:
                # Upsert across files while retaining one key per impacted transaction.
                con.execute("CREATE OR REPLACE TEMP TABLE file_impacted(transaction_id VARCHAR)")
                insert_rows(con, "file_impacted", [(i,) for i in ids], 1)
                con.execute("INSERT INTO impacted SELECT * FROM file_impacted ON CONFLICT DO NOTHING")
            stats["accepted_rows"] += len(accepted)
            stats["rejected_rows"] += len(rejected)
        if stats["input_rows"] != stats["accepted_rows"] + stats["duplicate_rows"] + stats["rejected_rows"]:
            raise RuntimeError("Row conservation check failed")
        if stats["input_rows"] and stats["rejected_rows"] / stats["input_rows"] > max_reject_rate:
            raise RuntimeError("Reject rate exceeded configured threshold; transaction rolled back")
        stats["impacted_transactions"] = con.execute("SELECT COUNT(*) FROM impacted").fetchone()[0]
        reconcile_sql = (SQL_DIR / "reconcile.sql").read_text()
        # Two statements; DuckDB parameters apply to the final INSERT.
        delete, insert = reconcile_sql.split(";", 1)
        con.execute(delete)
        con.execute(insert, [run_id])
        assignment = ", ".join(f"{m}=?" for m in METRICS)
        con.execute(f"UPDATE ops.runs SET status='SUCCESS', finished_at=?, {assignment} WHERE run_id=?",
                    [datetime.now(timezone.utc), *stats.values(), run_id])
        con.execute("COMMIT")
        return {"run_id": run_id, "status": "SUCCESS", **stats}
    except Exception as exc:
        con.execute("ROLLBACK")
        # Only run-level diagnostics survive an aborted transaction.
        con.execute("UPDATE ops.runs SET status='FAILED', finished_at=?, error=? WHERE run_id=?",
                    [datetime.now(timezone.utc), str(exc)[:1000], run_id])
        raise
