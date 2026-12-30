"""Execute all Metabase dashboard SQL queries against the active warehouse to verify validity."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

from config.settings import get_settings
from ingestion.load.db import DatabaseAdapter


def verify_queries(backend: str = "sqlite") -> int:
    cfg = get_settings(db_backend=backend)
    queries_dir = BASE_DIR / "dashboard" / "queries"
    sql_files = sorted(queries_dir.glob("*.sql"))
    total_stmts = 0

    with DatabaseAdapter(cfg) as db:
        for sql_file in sql_files:
            text = sql_file.read_text(encoding="utf-8")
            statements = [s.strip() for s in text.split(";") if s.strip() and not all(ln.strip().startswith("--") or not ln.strip() for ln in s.splitlines())]
            print(f"\n=== {sql_file.name} ===")
            for idx, stmt in enumerate(statements, start=1):
                rows = db.fetchall_dicts(stmt)
                total_stmts += 1
                print(f"  Query #{idx}: OK ({len(rows)} rows)")
                if rows:
                    print(f"    Sample row: {rows[0]}")
    print(f"\nVerified {total_stmts} SQL statements across {len(sql_files)} dashboard files.")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Execute and verify all dashboard SQL queries.")
    parser.add_argument("--backend", choices=["sqlite", "postgres"], default="sqlite")
    args = parser.parse_args()
    return verify_queries(args.backend)


if __name__ == "__main__":
    raise SystemExit(main())
