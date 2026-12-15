"""Command-line interface for the reproducible demo and individual runs."""
from __future__ import annotations
import argparse
import json
import sys
from pathlib import Path
from .generate import generate
from .pipeline import discover, load, open_database


def print_query(con, query):
    result = con.execute(query)
    cols = [column[0] for column in result.description]
    print(json.dumps([dict(zip(cols, row)) for row in result.fetchall()], default=str, indent=2))


def main():
    cli = argparse.ArgumentParser(prog="python -m recon.cli")
    sub = cli.add_subparsers(dest="command", required=True)
    gen = sub.add_parser("generate", help="generate two deterministic deliveries")
    gen.add_argument("--out", type=Path, default=Path("build/inbox"))
    gen.add_argument("--count", type=int, default=5000)
    gen.add_argument("--seed", type=int, default=42)
    run = sub.add_parser("run", help="ingest one delivery root")
    run.add_argument("--db", type=Path, default=Path("build/platform.duckdb"))
    run.add_argument("--inbox", type=Path, required=True)
    run.add_argument("--max-reject-rate", type=float, default=0.01)
    report = sub.add_parser("report", help="show operational and financial controls")
    report.add_argument("--db", type=Path, default=Path("build/platform.duckdb"))
    report.add_argument("--view", choices=["status", "totals", "exceptions", "runs", "quarantine"], default="status")
    args = cli.parse_args()
    try:
        if args.command == "generate":
            generate(args.out, args.count, args.seed)
            print(f"Generated synthetic deliveries in {args.out}")
        else:
            if args.command == "report" and not args.db.is_file():
                raise FileNotFoundError(args.db)
            args.db.parent.mkdir(parents=True, exist_ok=True)
            with open_database(args.db) as con:
                if args.command == "run":
                    print(json.dumps(load(con, discover(args.inbox), args.max_reject_rate), indent=2))
                else:
                    queries = {
                        "status": "SELECT reconciliation_status, SUM(transaction_count) AS count FROM gold.daily_status GROUP BY 1 ORDER BY 1",
                        "totals": "SELECT * FROM gold.daily_control_totals ORDER BY 1,2",
                        "exceptions": "SELECT * FROM gold.exceptions ORDER BY business_date,transaction_id LIMIT 100",
                        "runs": "SELECT * FROM ops.runs ORDER BY started_at DESC LIMIT 100",
                        "quarantine": "SELECT source,reason,COUNT(*) AS count FROM ops.quarantine GROUP BY 1,2 ORDER BY 1,2",
                    }
                    print_query(con, queries[args.view])
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
