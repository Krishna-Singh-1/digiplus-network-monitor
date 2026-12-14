"""
analysis/prb.py - DigiPlus IT, Night Shift Handover  (assessment A4 / rule R7)
=============================================================================
Mean PRB utilisation (%) across all clean, deduplicated readings.

Rule R7:
  * prb_util is a percentage from 0 to 100.
  * Missing PRB values (NULL in the database) are EXCLUDED from the average.
    They are not treated as 0, and they do not count in the denominator.
  * The mean is taken over all readings in the `readings` table, which the
    processor has already deduplicated.

How it works
------------
SQLite itself does the counting and averaging in one pass over the table, so
Python never holds the readings in memory:

    COUNT(*)         every reading (rows in the table)
    COUNT(prb_util)  readings whose prb_util is NOT NULL (valid PRB)
    AVG(prb_util)    mean of the non-NULL values (NULL if there are none)

A reading with prb_util = 0 is a valid reading and IS included.

Run from the project root:
    python -m analysis.prb --db data/readings_4.db
"""

import argparse
import sqlite3
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Optional, Sequence, Union

from analysis.traffic import TrafficError, open_database_readonly

DEFAULT_DB_PATH = Path("data") / "kpi_readings.db"

PRB_QUERY = """
SELECT COUNT(*), COUNT(prb_util), AVG(prb_util)
FROM readings
"""


class PrbError(Exception):
    """The database could not be read (missing file, missing table, ...)."""


@dataclass
class PrbResult:
    total_readings: int             # all clean readings
    valid_readings: int             # readings with a PRB value
    mean_prb: Optional[float]       # None when there is no valid PRB value

    @property
    def missing_readings(self) -> int:
        """Readings with no PRB value (excluded from the mean)."""
        return self.total_readings - self.valid_readings


def calculate_mean_prb(db_path: Union[str, Path] = DEFAULT_DB_PATH) -> PrbResult:
    """Mean PRB utilisation (R7) over the readings in the database at `db_path`."""
    try:
        connection = open_database_readonly(db_path)
    except TrafficError as error:       # same "missing/unreadable file" handling
        raise PrbError(str(error)) from error

    try:
        total, valid, mean = connection.execute(PRB_QUERY).fetchone()
    except sqlite3.Error as error:
        raise PrbError(f"Could not read table 'readings' from {db_path}: {error}") from error
    finally:
        connection.close()

    return PrbResult(total_readings=total, valid_readings=valid, mean_prb=mean)


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Mean PRB utilisation, excluding missing values (rule R7).")
    parser.add_argument("--db", default=str(DEFAULT_DB_PATH),
                        help=f"SQLite database (default: {DEFAULT_DB_PATH})")
    args = parser.parse_args(argv)

    try:
        result = calculate_mean_prb(args.db)
    except PrbError as error:
        print(f"ERROR: {error}")
        return 1

    print("Mean PRB utilisation (A4, rule R7)")
    print("----------------------------------")
    print(f"Database                  : {args.db}")
    print(f"Total clean readings      : {result.total_readings:,}")
    print(f"Readings with valid PRB   : {result.valid_readings:,}")
    print(f"Missing PRB readings      : {result.missing_readings:,}  (excluded)")
    if result.mean_prb is None:
        print("Mean PRB                  : n/a (no valid PRB readings)")
    else:
        print(f"Mean PRB                  : {result.mean_prb:.6f} %")
    return 0


if __name__ == "__main__":
    sys.exit(main())