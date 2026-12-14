"""
pipeline/reader.py - DigiPlus IT, Night Shift Handover
=======================================================
A streaming CSV reader for the mobile-network KPI file.

What it does
------------
* Opens data/kpi_5min.csv and reads it ONE ROW AT A TIME (csv.DictReader).
* Converts each row into a typed KPIRecord.
* Validates the row. Bad rows are counted and skipped; they never stop the run.
* Yields valid records in the SAME ORDER they appear in the file.

What it deliberately does NOT do
--------------------------------
No duplicate removal, no sorting, no traffic calculation, no incident or
sleeping-cell detection, no multiprocessing. Duplicates and late-arriving
readings are valid records, so they are passed on untouched. Later modules
decide what to do with them.

Quick test (from the project root):
    python -m pipeline.reader
"""

import csv
import math
import sys
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Iterator, List, Optional, Union

DEFAULT_CSV_PATH = Path("data") / "kpi_5min.csv"

# Every one of these columns must exist in the CSV header.
REQUIRED_COLUMNS = (
    "ingest_seq",
    "ts",
    "cell_id",
    "dl_bytes_total",
    "prb_util",
    "rrc_conn",
    "drop_calls",
    "call_attempts",
    "avail_sec",
)

# Columns that must never be empty. prb_util is NOT here: it may be empty.
NON_EMPTY_COLUMNS = tuple(name for name in REQUIRED_COLUMNS if name != "prb_util")

# Integer columns, converted with int().
INTEGER_COLUMNS = (
    "ingest_seq",
    "dl_bytes_total",
    "rrc_conn",
    "drop_calls",
    "call_attempts",
    "avail_sec",
)

PRB_MIN, PRB_MAX = 0.0, 100.0         # valid PRB utilisation range (%)
AVAIL_SEC_MIN, AVAIL_SEC_MAX = 0, 300  # valid availability seconds per interval


# --------------------------------------------------------------------------
# Errors
# --------------------------------------------------------------------------

class ReaderError(Exception):
    """A problem with the whole file (missing, empty, wrong header, unreadable).

    These stop the reader, because there is nothing sensible to read.
    """


class RowValidationError(ValueError):
    """A problem with ONE row. The reader counts it and moves on."""


# --------------------------------------------------------------------------
# Data structures
# --------------------------------------------------------------------------

@dataclass(frozen=True)
class KPIRecord:
    """One validated reading from one cell for one 5-minute interval."""

    ingest_seq: int            # unique ingestion sequence number
    ts: datetime               # interval start, timezone-aware, UTC
    cell_id: str               # e.g. "MH6609-3"
    dl_bytes_total: int        # CUMULATIVE download byte counter
    prb_util: Optional[float]  # PRB utilisation %, or None when missing
    rrc_conn: int              # RRC connections
    drop_calls: int            # dropped calls
    call_attempts: int         # call attempts
    avail_sec: int             # seconds the cell was available (0-300)


@dataclass
class ReaderStats:
    """Counters describing what the reader has seen so far.

    Kept separate from the reading logic: the reader only calls
    record_valid() / record_invalid(), and this class does the counting.
    """

    total_rows: int = 0          # every data row read, good or bad
    valid_rows: int = 0          # rows that became KPIRecords
    invalid_rows: int = 0        # rows skipped
    missing_prb_values: int = 0  # valid rows whose prb_util was empty
    # Why rows were rejected, e.g. {"'ts' is not a valid ISO 8601 UTC timestamp": 3}.
    # The reason texts never contain row values, so this dictionary stays small.
    invalid_reasons: Dict[str, int] = field(default_factory=dict)

    def record_valid(self, record: KPIRecord) -> None:
        self.valid_rows += 1
        if record.prb_util is None:
            self.missing_prb_values += 1

    def record_invalid(self, reason: str) -> None:
        self.invalid_rows += 1
        self.invalid_reasons[reason] = self.invalid_reasons.get(reason, 0) + 1

    def summary_lines(self) -> List[str]:
        """Human-readable summary, one string per line."""
        lines = [
            f"Total rows read     : {self.total_rows:,}",
            f"Valid rows          : {self.valid_rows:,}",
            f"Invalid rows        : {self.invalid_rows:,}",
            f"Missing prb_util    : {self.missing_prb_values:,}",
        ]
        if self.invalid_reasons:
            lines.append("Reasons rows were rejected:")
            for reason, count in sorted(self.invalid_reasons.items(),
                                        key=lambda item: -item[1]):
                lines.append(f"  {count:>8,}  {reason}")
        return lines


# --------------------------------------------------------------------------
# Parsing and validation of ONE row
# --------------------------------------------------------------------------

def parse_timestamp(text: str) -> datetime:
    """Parse an ISO 8601 UTC timestamp such as '2026-12-07T00:00:00Z'.

    Returns a timezone-aware datetime in UTC. Raises ValueError if the text
    is not ISO 8601 or carries no timezone (we refuse to guess a timezone).
    """
    # Older Python versions cannot read a trailing 'Z', so swap it for +00:00.
    parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("timestamp has no timezone")
    return parsed.astimezone(timezone.utc)


def parse_row(raw_row: Dict[str, str]) -> KPIRecord:
    """Turn one raw CSV row (all strings) into a validated KPIRecord.

    Raises RowValidationError with a short reason if anything is wrong.
    """
    # 1. Strip spaces and make sure required fields are not empty.
    clean: Dict[str, str] = {name: (raw_row[name] or "").strip()
                             for name in REQUIRED_COLUMNS}
    for name in NON_EMPTY_COLUMNS:
        if clean[name] == "":
            raise RowValidationError(f"empty value in '{name}'")

    # 2. Integer columns.
    integers: Dict[str, int] = {}
    for name in INTEGER_COLUMNS:
        try:
            integers[name] = int(clean[name])
        except ValueError:
            raise RowValidationError(f"'{name}' is not an integer") from None

    # 3. Timestamp.
    try:
        timestamp = parse_timestamp(clean["ts"])
    except ValueError:
        raise RowValidationError("'ts' is not a valid ISO 8601 UTC timestamp") from None

    # 4. prb_util: empty is allowed and stays None (never 0).
    prb_util: Optional[float] = None
    if clean["prb_util"] != "":
        try:
            prb_util = float(clean["prb_util"])
        except ValueError:
            raise RowValidationError("'prb_util' is not a number") from None
        # This test also rejects nan, because every comparison with nan is False.
        if not (PRB_MIN <= prb_util <= PRB_MAX):
            raise RowValidationError(f"'prb_util' is outside {PRB_MIN:g}-{PRB_MAX:g}")

    # 5. Availability seconds must fit inside one 5-minute interval.
    if not (AVAIL_SEC_MIN <= integers["avail_sec"] <= AVAIL_SEC_MAX):
        raise RowValidationError(f"'avail_sec' is outside {AVAIL_SEC_MIN}-{AVAIL_SEC_MAX}")

    return KPIRecord(
        ingest_seq=integers["ingest_seq"],
        ts=timestamp,
        cell_id=clean["cell_id"],
        dl_bytes_total=integers["dl_bytes_total"],
        prb_util=prb_util,
        rrc_conn=integers["rrc_conn"],
        drop_calls=integers["drop_calls"],
        call_attempts=integers["call_attempts"],
        avail_sec=integers["avail_sec"],
    )


# --------------------------------------------------------------------------
# File-level checks
# --------------------------------------------------------------------------

def check_file_is_usable(path: Path) -> None:
    """Raise ReaderError if the file is missing, not a file, or empty."""
    if not path.exists():
        raise ReaderError(f"CSV file not found: {path}. "
                          "Run from the project root and check the 'data' folder.")
    if not path.is_file():
        raise ReaderError(f"Path is not a regular file: {path}")
    if path.stat().st_size == 0:
        raise ReaderError(f"CSV file is empty (0 bytes): {path}")


def check_header(reader: csv.DictReader, path: Path) -> None:
    """Raise ReaderError if the header is missing or lacks required columns."""
    try:
        header = reader.fieldnames
    except csv.Error as error:
        raise ReaderError(f"Could not read the CSV header of {path}: {error}") from error

    if not header:
        raise ReaderError(f"CSV file has no header row: {path}")

    missing_columns = [name for name in REQUIRED_COLUMNS if name not in header]
    if missing_columns:
        raise ReaderError(
            f"CSV is missing required column(s): {', '.join(missing_columns)}. "
            f"Found: {', '.join(header)}")


# --------------------------------------------------------------------------
# The streaming interface
# --------------------------------------------------------------------------

def read_records(file_path: Union[str, Path] = DEFAULT_CSV_PATH,
                 stats: Optional[ReaderStats] = None) -> Iterator[KPIRecord]:
    """Yield validated KPIRecords one at a time, in file (ingestion) order.

    file_path : CSV to read (default: data/kpi_5min.csv).
    stats     : optional ReaderStats. Pass your own object to read the counters
                during or after iteration. If omitted, counts are discarded.

    This is a generator, so nothing is read until you start looping, and only
    one row is held in memory at a time. File-level problems (missing file,
    empty file, missing columns) raise ReaderError at the FIRST iteration.
    Bad rows are skipped and counted in `stats`.
    """
    path = Path(file_path)
    if stats is None:
        stats = ReaderStats()

    check_file_is_usable(path)

    try:
        # utf-8-sig drops a BOM if present; newline="" is what csv expects;
        # errors="replace" means odd bytes cannot crash the run (the damaged
        # row will simply fail validation).
        with path.open("r", newline="", encoding="utf-8-sig", errors="replace") as csv_file:
            reader = csv.DictReader(csv_file)
            check_header(reader, path)

            while True:
                try:
                    raw_row = next(reader)
                except StopIteration:
                    break
                except csv.Error:
                    # A row so broken the csv module could not split it.
                    stats.total_rows += 1
                    stats.record_invalid("row could not be parsed as CSV")
                    continue

                stats.total_rows += 1

                # DictReader stores surplus fields under the key None and
                # fills missing trailing fields with None.
                if raw_row.get(None) is not None or any(
                        raw_row.get(name) is None for name in REQUIRED_COLUMNS):
                    stats.record_invalid("wrong number of fields in row")
                    continue

                try:
                    record = parse_row(raw_row)
                except RowValidationError as error:
                    stats.record_invalid(str(error))
                    continue

                stats.record_valid(record)
                yield record

    except OSError as error:
        raise ReaderError(f"Could not read {path}: {error}") from error


# --------------------------------------------------------------------------
# Manual test: python -m pipeline.reader [optional/path/to/file.csv]
# --------------------------------------------------------------------------

def main() -> int:
    file_path = sys.argv[1] if len(sys.argv) > 1 else DEFAULT_CSV_PATH
    stats = ReaderStats()
    preview: List[KPIRecord] = []

    print(f"Reading {file_path} ...")
    try:
        # We only count rows and keep 3 for display, so memory stays tiny.
        for record in read_records(file_path, stats):
            if len(preview) < 3:
                preview.append(record)
    except ReaderError as error:
        print(f"ERROR: {error}")
        return 1

    print("\nFirst 3 valid records (file order):")
    for record in preview:
        print(f"  {record}")

    print("\nStatistics")
    print("----------")
    for line in stats.summary_lines():
        print(line)
    return 0


if __name__ == "__main__":
    sys.exit(main())