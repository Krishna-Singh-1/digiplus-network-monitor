"""
analysis/traffic.py - DigiPlus IT, Night Shift Handover  (assessment A2 / rule R3)
=================================================================================
Total download traffic across all cells, calculated from the cumulative
`dl_bytes_total` counter stored in the SQLite `readings` table.

Rule R3, applied to each cell independently, in chronological order:
  1. The first reading of a cell contributes 0 bytes.
  2. If current >= previous : interval traffic = current - previous.
  3. If current <  previous : the counter was reset, so the interval
                              traffic = current (it restarted from 0).
  4. Sum interval traffic over all cells (as an integer, in bytes).
  5. Convert to decimal GB (1 GB = 1,000,000,000 bytes) only at the very end.

How it stays memory-light
-------------------------
One SQL query returns the rows sorted by (cell_id, ts). That is exactly the
order of the table's primary key, so SQLite reads straight through the index
without sorting. We iterate the cursor row by row and remember only the
previous counter of the cell currently being read, so memory use is constant.

Run from the project root:
    python -m analysis.traffic --db data/readings_4.db
"""

import argparse
import sqlite3
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, Optional, Sequence, Tuple, Union

DEFAULT_DB_PATH = Path("data") / "kpi_readings.db"
BYTES_PER_GB = 1_000_000_000   # decimal GB, NOT 2**30

# ts is stored as fixed-format UTC text ('YYYY-MM-DDTHH:MM:SSZ'), so sorting
# it as text is the same as sorting it chronologically.
TRAFFIC_QUERY = """
SELECT cell_id, dl_bytes_total
FROM readings
ORDER BY cell_id, ts
"""


class TrafficError(Exception):
    """The database could not be read (missing file, missing table, ...)."""


@dataclass
class TrafficResult:
    total_bytes: int = 0       # exact integer sum of all interval traffic
    cells: int = 0             # distinct cells seen
    readings: int = 0          # rows scanned
    counter_resets: int = 0    # intervals where the counter went backwards

    @property
    def total_gb(self) -> float:
        return bytes_to_gb(self.total_bytes)


def bytes_to_gb(total_bytes: int) -> float:
    """Bytes -> decimal gigabytes."""
    return total_bytes / BYTES_PER_GB


def interval_traffic(previous_counter: int, current_counter: int) -> int:
    """Traffic in one interval, given two consecutive counter readings."""
    if current_counter >= previous_counter:
        # Normal case: the counter only grows, so the difference is the traffic.
        return current_counter - previous_counter
    # Counter went DOWN -> it was reset (e.g. the cell restarted) and began
    # counting again from 0. Everything it has counted since the reset is
    # therefore the current value itself. (Whatever was counted between the
    # previous reading and the reset is unknowable, so it is not added.)
    return current_counter


def accumulate_traffic(rows: Iterable[Tuple[str, int]]) -> TrafficResult:
    """Apply rule R3 to (cell_id, counter) rows.

    The rows MUST be grouped by cell and, within each cell, in chronological
    order. Only the previous counter of the current cell is kept in memory.
    """
    result = TrafficResult()
    current_cell: Optional[str] = None
    previous_counter = 0

    for cell_id, counter in rows:
        result.readings += 1

        if cell_id != current_cell:
            # New cell: it has no previous reading, so this first reading
            # contributes zero traffic. Previous counters are never shared
            # between cells.
            current_cell = cell_id
            result.cells += 1
        else:
            if counter < previous_counter:
                result.counter_resets += 1
            result.total_bytes += interval_traffic(previous_counter, counter)

        previous_counter = counter

    return result


def open_database_readonly(db_path: Union[str, Path]) -> sqlite3.Connection:
    """Open an EXISTING database read-only (never creates an empty file)."""
    path = Path(db_path)
    if not path.is_file():
        raise TrafficError(f"Database not found: {path}. "
                           "Run the processor first (python -m pipeline.processor).")
    try:
        return sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True)
    except sqlite3.Error as error:
        raise TrafficError(f"Could not open database {path}: {error}") from error


def calculate_total_traffic(db_path: Union[str, Path] = DEFAULT_DB_PATH) -> TrafficResult:
    """Total traffic (R3) over every cell in the database at `db_path`."""
    connection = open_database_readonly(db_path)
    try:
        # Iterating the cursor fetches rows lazily; nothing is loaded up front.
        cursor = connection.execute(TRAFFIC_QUERY)
        return accumulate_traffic(cursor)
    except sqlite3.Error as error:
        raise TrafficError(
            f"Could not read table 'readings' from {db_path}: {error}") from error
    finally:
        connection.close()


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Total download traffic from cumulative counters (rule R3).")
    parser.add_argument("--db", default=str(DEFAULT_DB_PATH),
                        help=f"SQLite database (default: {DEFAULT_DB_PATH})")
    args = parser.parse_args(argv)

    try:
        result = calculate_total_traffic(args.db)
    except TrafficError as error:
        print(f"ERROR: {error}")
        return 1

    print("Total traffic (A2, rule R3)")
    print("---------------------------")
    print(f"Database           : {args.db}")
    print(f"Cells              : {result.cells:,}")
    print(f"Readings scanned   : {result.readings:,}")
    print(f"Counter resets     : {result.counter_resets:,}")
    print(f"Total traffic      : {result.total_bytes:,} bytes")
    print(f"Total traffic      : {result.total_gb:,.6f} GB  (decimal: 1 GB = 1,000,000,000 bytes)")
    return 0


if __name__ == "__main__":
    sys.exit(main())