"""Apply late-arriving rows to an existing database, safely.

1. Back up the database to <name>_before_late.db (never overwritten).
2. Run the existing processor on the late file only, with reset=False.
3. Compare the database with the backup to report what really changed.
"""
import argparse
import os
import sqlite3
from typing import Dict, List, Optional

from analysis.traffic import open_database_readonly
from pipeline.processor import process_file
from pipeline.reader import ReaderStats, read_records


def backup_path_for(db_path: str) -> str:
    root, ext = os.path.splitext(db_path)
    return f"{root}_before_late{ext}"


def back_up(db_path: str, backup_path: str) -> None:
    if os.path.exists(backup_path):
        raise RuntimeError(
            f"{backup_path} already exists, so the late file may already be "
            "applied. Nothing was changed.")
    source = open_database_readonly(db_path)  # fails if the DB is missing
    try:
        target = sqlite3.connect(backup_path)
        try:
            source.backup(target)
        finally:
            target.close()
    finally:
        source.close()


def compare(db_path: str, backup_path: str) -> Dict[str, int]:
    connection = sqlite3.connect(db_path)
    try:
        connection.execute("ATTACH DATABASE ? AS old", (backup_path,))

        def count(sql: str) -> int:
            return connection.execute(sql).fetchone()[0]

        join = "o.cell_id = n.cell_id AND o.ts = n.ts"
        return {
            "before": count("SELECT COUNT(*) FROM old.readings"),
            "after": count("SELECT COUNT(*) FROM main.readings"),
            "inserted": count(
                "SELECT COUNT(*) FROM main.readings n WHERE NOT EXISTS "
                f"(SELECT 1 FROM old.readings o WHERE {join})"),
            "replaced": count(
                "SELECT COUNT(*) FROM main.readings n JOIN old.readings o "
                f"ON {join} WHERE n.ingest_seq > o.ingest_seq"),
            "lost": count(
                "SELECT COUNT(*) FROM old.readings o WHERE NOT EXISTS "
                f"(SELECT 1 FROM main.readings n WHERE {join})"),
        }
    finally:
        connection.close()


def apply_late(csv_path: str, db_path: str) -> Dict[str, int]:
    # Count the file first: a missing or bad file stops before any change.
    stats = ReaderStats()
    for _ in read_records(csv_path, stats):
        pass

    backup_path = backup_path_for(db_path)
    back_up(db_path, backup_path)
    process_file(csv_path, db_path, late_policy="accept", reset=False)

    result = compare(db_path, backup_path)
    result["rows_read"] = stats.total_rows
    result["invalid"] = stats.invalid_rows
    result["ignored"] = (stats.valid_rows - result["inserted"]
                         - result["replaced"])
    return result


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Apply late KPI rows")
    parser.add_argument("--csv", default="data/kpi_late.csv")
    parser.add_argument("--db", required=True)
    args = parser.parse_args(argv)
    try:
        r = apply_late(args.csv, args.db)
    except Exception as error:  # report any failure in plain text
        print(f"Error: {error}")
        return 1
    print(f"Rows read:             {r['rows_read']}")
    print(f"Invalid rows:          {r['invalid']}")
    print(f"New readings inserted: {r['inserted']}")
    print(f"Readings replaced:     {r['replaced']}")
    print(f"Duplicates ignored:    {r['ignored']}")
    print(f"Unique before:         {r['before']}")
    print(f"Unique after:          {r['after']}")
    print(f"Old readings lost:     {r['lost']}")
    print(f"Backup: {backup_path_for(args.db)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())