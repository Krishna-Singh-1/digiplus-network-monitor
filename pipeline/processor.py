"""
pipeline/processor.py - DigiPlus IT, Night Shift Handover
==========================================================
Deduplicates KPI readings and stores them in SQLite.

Architecture (one reader, N workers, one writer)
------------------------------------------------

    read_records()  -->  batches  -->  workers  -->  SQLite writer
    (main process)      (bounded)     (reduce)       (main process)

1. MAIN PROCESS reads records one at a time through read_records(). It checks
   lateness (see below) and groups records into batches of `batch_size`.
2. WORKERS (a process pool, or the main process itself when workers == 1)
   reduce each batch: duplicates inside the batch are collapsed, keeping the
   highest ingest_seq, and timestamps are formatted for storage.
3. MAIN PROCESS writes each reduced batch to SQLite with an UPSERT that only
   replaces a stored row when the new ingest_seq is HIGHER. That resolves
   duplicates that sit in different batches, in any arrival order.

Why one writer? SQLite allows one writer at a time, so letting workers write
would only create lock contention. Workers do the CPU-only part; the main
process owns the database.

Memory is bounded: at most (workers * 2 + 1) batches exist at once, and the
set of keys lives in SQLite on disk, not in Python memory.

Late arrivals
-------------
The CSV has no arrival clock, only ingestion order. So "lateness" of a row is:

    lateness = (newest interval timestamp seen so far) - (row's own ts)

The assessment says readings can arrive up to 2 hours late. Such rows are
valid and are processed exactly like any other (a late duplicate with a
higher ingest_seq still wins). A row later than the limit is out of spec.
It is NEVER dropped silently:
  * late_policy="accept" (default): it is kept and counted in
    `late_beyond_limit`, with a warning in the summary.
  * late_policy="reject": it is dropped and counted in `late_rejected`.

Not in this module: traffic calculation, incident or sleeping-cell
detection, dashboard.

Run from the project root:
    python -m pipeline.processor --workers 4
"""

import argparse
import sqlite3
import sys
import time
from collections import deque
from concurrent.futures import Future, ProcessPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Deque, Iterator, List, Optional, Tuple, Union

from pipeline.reader import DEFAULT_CSV_PATH, ReaderError, ReaderStats, KPIRecord, read_records

DEFAULT_DB_PATH = Path("data") / "kpi_readings.db"
DEFAULT_BATCH_SIZE = 5000
MAX_LATE_SECONDS = 2 * 60 * 60           # assessment rule: up to 2 hours late
LATE_POLICIES = ("accept", "reject")
UTC_TEXT_FORMAT = "%Y-%m-%dT%H:%M:%SZ"   # how ts is stored, e.g. 2026-12-07T00:00:00Z

# A "row" is a plain tuple: cheap to send to a worker process.
#   (cell_id, ts_epoch, ingest_seq, dl_bytes_total, prb_util,
#    rrc_conn, drop_calls, call_attempts, avail_sec)
Row = Tuple[str, int, int, int, Optional[float], int, int, int, int]
# A "database row" is the same data with ts as UTC text, in table column order.
DbRow = Tuple[str, str, int, int, Optional[float], int, int, int, int]
CELL, TS_EPOCH, SEQ = 0, 1, 2            # positions inside a Row

CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS readings (
    cell_id        TEXT    NOT NULL,
    ts             TEXT    NOT NULL,   -- ISO 8601 UTC, always 'YYYY-MM-DDTHH:MM:SSZ'
    ingest_seq     INTEGER NOT NULL,
    dl_bytes_total INTEGER NOT NULL,   -- cumulative counter (raw, unprocessed)
    prb_util       REAL,               -- NULL when missing (never 0)
    rrc_conn       INTEGER NOT NULL,
    drop_calls     INTEGER NOT NULL,
    call_attempts  INTEGER NOT NULL,
    avail_sec      INTEGER NOT NULL,
    PRIMARY KEY (cell_id, ts)
) WITHOUT ROWID
"""

# Insert, or on a (cell_id, ts) clash overwrite ONLY IF the new ingest_seq is
# higher. If the WHERE is false, SQLite leaves the stored row untouched.
UPSERT_SQL = """
INSERT INTO readings
    (cell_id, ts, ingest_seq, dl_bytes_total, prb_util,
     rrc_conn, drop_calls, call_attempts, avail_sec)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (cell_id, ts) DO UPDATE SET
    ingest_seq     = excluded.ingest_seq,
    dl_bytes_total = excluded.dl_bytes_total,
    prb_util       = excluded.prb_util,
    rrc_conn       = excluded.rrc_conn,
    drop_calls     = excluded.drop_calls,
    call_attempts  = excluded.call_attempts,
    avail_sec      = excluded.avail_sec
WHERE excluded.ingest_seq > readings.ingest_seq
"""


class ProcessorError(Exception):
    """A problem with the database side of processing."""


# --------------------------------------------------------------------------
# Statistics
# --------------------------------------------------------------------------

@dataclass
class ProcessingStats:
    """Everything worth reporting about one run."""

    worker_count: int = 1
    batch_size: int = DEFAULT_BATCH_SIZE
    late_policy: str = "accept"

    # From the reader
    rows_read: int = 0
    valid_rows: int = 0
    invalid_rows: int = 0
    missing_prb_values: int = 0

    # Late arrivals
    late_rows: int = 0                # older than the newest interval seen
    late_beyond_limit: int = 0        # ...by more than the 2-hour limit
    late_rejected: int = 0            # dropped (only with late_policy="reject")
    max_lateness_seconds: int = 0

    # Deduplication
    rows_processed: int = 0           # valid rows that reached deduplication
    batches: int = 0
    unique_readings: int = 0          # distinct (cell_id, ts) now in the database
    duplicate_rows: int = 0           # rows that did not create a new reading
    collapsed_in_batch: int = 0       # duplicates removed inside a batch (workers)
    replaced_readings: int = 0        # stored reading overwritten by higher seq
    ignored_lower_seq: int = 0        # incoming reading lost to a higher stored seq

    duration_seconds: float = 0.0
    db_path: str = ""

    @property
    def throughput_rows_per_second(self) -> float:
        """Rows read per second of processing time (0.0 if duration is zero)."""
        if self.duration_seconds <= 0:
            return 0.0
        return self.rows_read / self.duration_seconds

    def summary_lines(self, max_late_seconds: int = MAX_LATE_SECONDS) -> List[str]:
        lines = [
            f"Workers                  : {self.worker_count}",
            f"Batch size               : {self.batch_size:,}  ({self.batches:,} batches)",
            f"Rows read                : {self.rows_read:,}",
            f"Valid rows               : {self.valid_rows:,}",
            f"Invalid rows (skipped)   : {self.invalid_rows:,}",
            f"Missing prb_util         : {self.missing_prb_values:,}",
            f"Late rows                : {self.late_rows:,}  (max lateness {self.max_lateness_seconds / 3600:.2f} h)",
            f"  beyond {max_late_seconds / 3600:g} h limit     : {self.late_beyond_limit:,}",
            f"  rejected (policy '{self.late_policy}') : {self.late_rejected:,}",
            f"Rows deduplicated        : {self.rows_processed:,}",
            f"Unique readings          : {self.unique_readings:,}",
            f"Duplicate rows           : {self.duplicate_rows:,}",
            f"  collapsed in batch     : {self.collapsed_in_batch:,}",
            f"  replaced stored (higher seq) : {self.replaced_readings:,}",
            f"  ignored (lower seq)    : {self.ignored_lower_seq:,}",
            f"Processing time          : {self.duration_seconds:.2f} s",
            f"Throughput               : {self.throughput_rows_per_second:,.0f} rows/second",
            f"Database                 : {self.db_path}",
        ]
        if self.late_beyond_limit and self.late_policy == "accept":
            lines.append(
                f"WARNING: {self.late_beyond_limit:,} row(s) were later than the limit. "
                "They were kept (late_policy='accept'); use 'reject' to drop them.")
        return lines


# --------------------------------------------------------------------------
# Step 1 (main process): records -> bounded batches, with lateness checks
# --------------------------------------------------------------------------

def record_to_row(record: KPIRecord) -> Row:
    """Flatten a KPIRecord into a small tuple. ts becomes whole epoch seconds."""
    return (record.cell_id, int(record.ts.timestamp()), record.ingest_seq,
            record.dl_bytes_total, record.prb_util, record.rrc_conn,
            record.drop_calls, record.call_attempts, record.avail_sec)


def generate_batches(csv_path: Union[str, Path],
                     reader_stats: ReaderStats,
                     stats: ProcessingStats,
                     max_late_seconds: int) -> Iterator[List[Row]]:
    """Stream the CSV and yield lists of at most stats.batch_size rows.

    Lateness is judged here, in the main process, because it depends on the
    file order. Doing it here keeps results identical for any worker count.
    """
    batch: List[Row] = []
    newest_ts: Optional[int] = None   # the "watermark": newest interval so far

    for record in read_records(csv_path, reader_stats):
        row = record_to_row(record)
        ts_epoch = row[TS_EPOCH]

        if newest_ts is None or ts_epoch >= newest_ts:
            newest_ts = ts_epoch
        else:
            lateness = newest_ts - ts_epoch
            stats.late_rows += 1
            stats.max_lateness_seconds = max(stats.max_lateness_seconds, lateness)
            if lateness > max_late_seconds:
                stats.late_beyond_limit += 1
                if stats.late_policy == "reject":
                    stats.late_rejected += 1   # counted, never silent
                    continue

        batch.append(row)
        if len(batch) >= stats.batch_size:
            yield batch
            batch = []

    if batch:
        yield batch


# --------------------------------------------------------------------------
# Step 2 (workers): reduce one batch
# --------------------------------------------------------------------------

@dataclass
class BatchResult:
    rows_in: int               # rows the batch started with
    db_rows: List[DbRow]       # one row per (cell_id, ts), highest ingest_seq


def format_utc(ts_epoch: int) -> str:
    """Epoch seconds -> 'YYYY-MM-DDTHH:MM:SSZ' (always UTC)."""
    return datetime.fromtimestamp(ts_epoch, tz=timezone.utc).strftime(UTC_TEXT_FORMAT)


def reduce_batch(rows: List[Row]) -> BatchResult:
    """Collapse duplicates inside one batch. Pure function, safe in a worker.

    For each (cell_id, ts) keep the row with the highest ingest_seq,
    whatever order the rows arrived in.
    """
    best_by_key = {}
    for row in rows:
        key = (row[CELL], row[TS_EPOCH])
        current = best_by_key.get(key)
        if current is None or row[SEQ] > current[SEQ]:
            best_by_key[key] = row

    db_rows: List[DbRow] = [
        (row[0], format_utc(row[1]), row[2], row[3], row[4], row[5], row[6], row[7], row[8])
        for row in best_by_key.values()
    ]
    return BatchResult(rows_in=len(rows), db_rows=db_rows)


# --------------------------------------------------------------------------
# Step 3 (main process): SQLite
# --------------------------------------------------------------------------

def open_database(db_path: Union[str, Path], reset: bool) -> sqlite3.Connection:
    """Open (and create) the database. With reset=True the table starts empty."""
    path = Path(db_path)
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        connection = sqlite3.connect(str(path))
        connection.execute("PRAGMA journal_mode=WAL")      # readers don't block the writer
        connection.execute("PRAGMA synchronous=NORMAL")    # faster, still safe with WAL
        if reset:
            connection.execute("DROP TABLE IF EXISTS readings")
        connection.execute(CREATE_TABLE_SQL)
        connection.commit()
        return connection
    except (sqlite3.Error, OSError) as error:
        raise ProcessorError(f"Could not open database {path}: {error}") from error


def count_readings(connection: sqlite3.Connection) -> int:
    return connection.execute("SELECT COUNT(*) FROM readings").fetchone()[0]


def write_batch(connection: sqlite3.Connection, db_rows: List[DbRow]) -> Tuple[int, int, int]:
    """Upsert one reduced batch in a single transaction.

    Returns (inserted, replaced, ignored):
      inserted - brand new (cell_id, ts) keys
      replaced - existing rows overwritten because the new ingest_seq was higher
      ignored  - rows not stored because the existing ingest_seq was higher
    """
    count_before = count_readings(connection)
    changes_before = connection.total_changes
    try:
        with connection:   # commits on success, rolls back on error
            connection.executemany(UPSERT_SQL, db_rows)
    except sqlite3.Error as error:
        raise ProcessorError(f"Database write failed: {error}") from error

    changed = connection.total_changes - changes_before      # inserts + replacements
    inserted = count_readings(connection) - count_before
    replaced = changed - inserted
    ignored = len(db_rows) - changed
    return inserted, replaced, ignored


def apply_result(connection: sqlite3.Connection, stats: ProcessingStats,
                 result: BatchResult) -> None:
    """Write one reduced batch and fold its numbers into the statistics."""
    inserted, replaced, ignored = write_batch(connection, result.db_rows)
    stats.batches += 1
    stats.rows_processed += result.rows_in
    stats.collapsed_in_batch += result.rows_in - len(result.db_rows)
    stats.replaced_readings += replaced
    stats.ignored_lower_seq += ignored
    stats.duplicate_rows = (stats.collapsed_in_batch
                            + stats.replaced_readings + stats.ignored_lower_seq)


# --------------------------------------------------------------------------
# Putting it together
# --------------------------------------------------------------------------

def run_batches(batches: Iterator[List[Row]], connection: sqlite3.Connection,
                stats: ProcessingStats) -> None:
    """Send batches through the workers and write the results, in order."""
    if stats.worker_count == 1:
        # No process pool: simplest path, and a handy baseline for testing.
        for batch in batches:
            apply_result(connection, stats, reduce_batch(batch))
        return

    # Keep only a few batches "in flight" so memory stays bounded. Results are
    # collected oldest-first, so writes happen in file order.
    max_in_flight = stats.worker_count * 2
    pending: Deque["Future[BatchResult]"] = deque()
    with ProcessPoolExecutor(max_workers=stats.worker_count) as pool:
        for batch in batches:
            pending.append(pool.submit(reduce_batch, batch))
            if len(pending) >= max_in_flight:
                apply_result(connection, stats, pending.popleft().result())
        while pending:
            apply_result(connection, stats, pending.popleft().result())


def process_file(csv_path: Union[str, Path] = DEFAULT_CSV_PATH,
                 db_path: Union[str, Path] = DEFAULT_DB_PATH,
                 workers: int = 1,
                 batch_size: int = DEFAULT_BATCH_SIZE,
                 max_late_seconds: int = MAX_LATE_SECONDS,
                 late_policy: str = "accept",
                 reset: bool = True) -> ProcessingStats:
    """Read, deduplicate and store a KPI CSV. Returns the run statistics.

    workers          1 = no process pool; 2+ = that many worker processes.
    batch_size       rows per batch (controls memory use).
    max_late_seconds lateness limit (default 2 hours).
    late_policy      "accept" keeps over-limit rows (flagged); "reject" drops them.
    reset            True = start from an empty table; False = add to the
                     existing table (the upsert still keeps the highest seq).

    Raises ValueError for bad arguments, ReaderError for CSV file problems,
    ProcessorError for database problems.
    """
    if workers < 1:
        raise ValueError("workers must be at least 1")
    if batch_size < 1:
        raise ValueError("batch_size must be at least 1")
    if max_late_seconds < 0:
        raise ValueError("max_late_seconds cannot be negative")
    if late_policy not in LATE_POLICIES:
        raise ValueError(f"late_policy must be one of {LATE_POLICIES}")

    stats = ProcessingStats(worker_count=workers, batch_size=batch_size,
                            late_policy=late_policy, db_path=str(db_path))
    reader_stats = ReaderStats()
    started = time.perf_counter()

    connection = open_database(db_path, reset)
    try:
        batches = generate_batches(csv_path, reader_stats, stats, max_late_seconds)
        run_batches(batches, connection, stats)
        stats.unique_readings = count_readings(connection)
    finally:
        connection.close()

    stats.rows_read = reader_stats.total_rows
    stats.valid_rows = reader_stats.valid_rows
    stats.invalid_rows = reader_stats.invalid_rows
    stats.missing_prb_values = reader_stats.missing_prb_values
    stats.duration_seconds = time.perf_counter() - started
    return stats


# --------------------------------------------------------------------------
# Command line
# --------------------------------------------------------------------------

def main() -> int:
    parser = argparse.ArgumentParser(description="Deduplicate KPI readings into SQLite.")
    parser.add_argument("--csv", default=str(DEFAULT_CSV_PATH), help="input CSV")
    parser.add_argument("--db", default=str(DEFAULT_DB_PATH), help="output SQLite file")
    parser.add_argument("--workers", type=int, default=1, help="worker processes (default 1)")
    parser.add_argument("--batch-size", type=int, default=DEFAULT_BATCH_SIZE)
    parser.add_argument("--max-late-hours", type=float, default=MAX_LATE_SECONDS / 3600)
    parser.add_argument("--late-policy", choices=LATE_POLICIES, default="accept")
    parser.add_argument("--no-reset", action="store_true",
                        help="keep existing rows in the database")
    args = parser.parse_args()

    try:
        stats = process_file(args.csv, args.db, args.workers, args.batch_size,
                             int(args.max_late_hours * 3600), args.late_policy,
                             reset=not args.no_reset)
    except (ReaderError, ProcessorError, ValueError) as error:
        print(f"ERROR: {error}")
        return 1

    print("Processing complete")
    print("-------------------")
    for line in stats.summary_lines(int(args.max_late_hours * 3600)):
        print(line)
    return 0


if __name__ == "__main__":
    sys.exit(main())
