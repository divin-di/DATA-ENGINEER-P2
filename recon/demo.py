"""Produce a reproducible benchmark and before/after reconciliation evidence."""
from __future__ import annotations
import argparse
import json
import tempfile
import time
from pathlib import Path

from .generate import generate
from .pipeline import discover, load, open_database


def counts(con):
    return dict(con.execute("""
        SELECT reconciliation_status, count(*) FROM gold.reconciliation
        GROUP BY 1 ORDER BY 1
    """).fetchall())


def snapshot(con):
    return con.execute("SELECT * FROM gold.reconciliation ORDER BY transaction_id").fetchall()


def demo(root, n, seed):
    generate(root / "inbox", n, seed)
    with open_database(root / "demo.duckdb") as con:
        result = {"transactions_requested": n, "seed": seed, "runs": []}
        for stage in ("initial", "corrections", "corrections"):
            start = time.perf_counter()
            stats = load(con, discover(root / "inbox" / stage), max_reject_rate=0.05)
            result["runs"].append({"delivery": stage, **{k: v for k, v in stats.items() if k != "run_id"},
                                   "elapsed_seconds": round(time.perf_counter() - start, 3),
                                   "reconciliation": counts(con)})
            if len(result["runs"]) == 2:
                before_replay = snapshot(con)
        result["replay_preserved_gold"] = before_replay == snapshot(con)
        result["quarantine"] = dict(con.execute("SELECT reason, COUNT(*) FROM ops.quarantine GROUP BY 1 ORDER BY 1").fetchall())
        result["row_conservation"] = (
            con.execute("SELECT COUNT(*) FROM bronze.raw_rows").fetchone()[0] ==
            con.execute("SELECT SUM(input_rows) FROM ops.runs WHERE status='SUCCESS'").fetchone()[0] ==
            con.execute("SELECT SUM(accepted_rows+duplicate_rows+rejected_rows) FROM ops.runs WHERE status='SUCCESS'").fetchone()[0])
        return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=5000)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as work:
        print(json.dumps(demo(Path(work), args.count, args.seed), indent=2))


if __name__ == "__main__":
    main()
