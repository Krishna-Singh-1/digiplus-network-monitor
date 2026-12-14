"""A3/A7: unplanned network incident detection (rules R4, R5, R6).

Metadata is read from two CSV files (never guessed from cell names):
    cell -> site : cell_id,site_id
    maintenance  : site_id,start_ist,end_ist (IST, YYYY-MM-DD HH:MM)
"""
import argparse
import csv
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Dict, Iterable, Iterator, List, Optional, Tuple

from analysis.traffic import TrafficError, open_database_readonly

DEFAULT_DB_PATH = "data/kpi_readings.db"
INTERVAL = timedelta(minutes=5)
MIN_DOWN_INTERVALS = 3  # change request (was 2)
TS_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
IST = timezone(timedelta(hours=5, minutes=30))
IST_FORMAT = "%Y-%m-%d %H:%M"

Windows = Dict[str, List[Tuple[datetime, datetime]]]


class IncidentError(Exception):
    """Raised when the database or metadata cannot be used."""


@dataclass(frozen=True)
class CellIncident:
    cell_id: str
    start: datetime
    end: datetime  # exclusive: last down reading + 5 minutes


@dataclass(frozen=True)
class SiteIncident:
    site_id: str
    start: datetime
    end: datetime
    cells: Tuple[str, ...]


def parse_ts(text: str) -> datetime:
    return datetime.strptime(text, TS_FORMAT).replace(tzinfo=timezone.utc)


def parse_ist(text: str) -> datetime:
    """Maintenance times are IST; convert to UTC to match the readings."""
    local = datetime.strptime(text, IST_FORMAT).replace(tzinfo=IST)
    return local.astimezone(timezone.utc)


def find_cell_incidents(
        rows: Iterable[Tuple[str, str]],
        min_intervals: int = MIN_DOWN_INTERVALS) -> Iterator[CellIncident]:
    """Turn down readings (cell_id, ts), sorted by cell then ts, into incidents.

    Only down readings are passed in, so both a missing reading and a
    non-down reading show up as a jump in time, which ends the run.
    """
    cell: Optional[str] = None
    start = end = None
    for cell_id, ts_text in rows:
        ts = parse_ts(ts_text)
        if cell_id == cell and ts == end:  # continues the current run
            end = ts + INTERVAL
            continue
        if cell is not None and end - start >= min_intervals * INTERVAL:
            yield CellIncident(cell, start, end)
        cell, start, end = cell_id, ts, ts + INTERVAL
    if cell is not None and end - start >= min_intervals * INTERVAL:
        yield CellIncident(cell, start, end)


def detect_cell_incidents(
        db_path: str,
        min_intervals: int = MIN_DOWN_INTERVALS) -> List[CellIncident]:
    """R4 + R5: stream only the down readings from the database."""
    try:
        connection = open_database_readonly(db_path)
        try:
            cursor = connection.execute(
                "SELECT cell_id, ts FROM readings "
                "WHERE avail_sec = 0 ORDER BY cell_id, ts")
            return list(find_cell_incidents(cursor, min_intervals))
        finally:
            connection.close()
    except (sqlite3.Error, TrafficError) as error:
        raise IncidentError(str(error)) from error


def merge_site_incidents(incidents: Iterable[CellIncident],
                         cell_sites: Dict[str, str]) -> List[SiteIncident]:
    """R5: merge overlapping incidents of the same site."""
    incidents = list(incidents)
    missing = sorted({i.cell_id for i in incidents} - set(cell_sites))
    if missing:
        raise IncidentError("No site mapping for cells: " + ", ".join(missing))

    merged: List[SiteIncident] = []
    for item in sorted(incidents,
                       key=lambda i: (cell_sites[i.cell_id], i.start, i.end)):
        site = cell_sites[item.cell_id]
        last = merged[-1] if merged else None
        # Strict "<": incidents that only touch (end == start) do not overlap.
        if last and last.site_id == site and item.start < last.end:
            cells = tuple(sorted(set(last.cells) | {item.cell_id}))
            merged[-1] = SiteIncident(site, last.start,
                                      max(last.end, item.end), cells)
        else:
            merged.append(SiteIncident(site, item.start, item.end,
                                       (item.cell_id,)))
    return merged


def is_planned(incident: SiteIncident, windows: Windows) -> bool:
    """R6: fully inside ONE maintenance window of the same site."""
    return any(start <= incident.start and incident.end <= end
               for start, end in windows.get(incident.site_id, []))


def _read_csv(path: str, columns: List[str]) -> Iterator[Dict[str, str]]:
    try:
        with open(path, newline="", encoding="utf-8-sig") as handle:
            reader = csv.DictReader(handle)
            if not set(columns) <= set(reader.fieldnames or []):
                raise IncidentError(f"{path} needs columns: {', '.join(columns)}")
            for row in reader:
                if not all((row[c] or "").strip() for c in columns):
                    raise IncidentError(f"{path}: empty value in {row}")
                yield {c: row[c].strip() for c in columns}
    except OSError as error:
        raise IncidentError(f"Cannot read {path}: {error}") from error


def load_cell_sites(path: str) -> Dict[str, str]:
    sites: Dict[str, str] = {}
    for row in _read_csv(path, ["cell_id", "site_id"]):
        if sites.setdefault(row["cell_id"], row["site_id"]) != row["site_id"]:
            raise IncidentError(f"{row['cell_id']} is mapped to two sites")
    return sites


def load_windows(path: str) -> Windows:
    windows: Windows = {}
    for row in _read_csv(path, ["site_id", "start_ist", "end_ist"]):
        try:
            start = parse_ist(row["start_ist"])
            end = parse_ist(row["end_ist"])
        except ValueError as error:
            raise IncidentError(f"{path}: {error}") from error
        if end <= start:
            raise IncidentError(f"{path}: window end must be after start: {row}")
        windows.setdefault(row["site_id"], []).append((start, end))
    return windows


def non_active_cells(path: str) -> Dict[str, str]:
    """Cells whose optional 'status' column is not 'active' (for a warning)."""
    with open(path, newline="", encoding="utf-8-sig") as handle:
        return {row["cell_id"].strip(): row["status"].strip()
                for row in csv.DictReader(handle)
                if (row.get("status") or "active").strip() != "active"}


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="A3 incident detection")
    parser.add_argument("--db", default=DEFAULT_DB_PATH)
    parser.add_argument("--sites", help="CSV: cell_id,site_id")
    parser.add_argument("--maintenance", help="CSV: site_id,start_ist,end_ist")
    parser.add_argument("--min-intervals", type=int,
                        default=MIN_DOWN_INTERVALS,
                        help="use 2 for the original A3 rule")
    args = parser.parse_args(argv)
    try:
        cells = detect_cell_incidents(args.db, args.min_intervals)
        print(f"Cell-level incidents:       {len(cells)}")
        if not args.sites or not args.maintenance:
            print("Site, planned and unplanned counts NOT calculated: "
                  "provide both --sites and --maintenance.")
            return 2
        sites = merge_site_incidents(cells, load_cell_sites(args.sites))
        windows = load_windows(args.maintenance)
        inactive = non_active_cells(args.sites)
    except IncidentError as error:
        print(f"Error: {error}")
        return 1

    unplanned = [i for i in sites if not is_planned(i, windows)]
    print(f"Merged site-level incidents: {len(sites)}")
    print(f"Planned incidents:          {len(sites) - len(unplanned)}")
    print(f"Unplanned incidents:        {len(unplanned)}")
    for item in unplanned:
        print(f"  {item.site_id}  {item.start:{TS_FORMAT}} -> "
              f"{item.end:{TS_FORMAT}}  cells: {', '.join(item.cells)}")
    for cell_id in sorted({i.cell_id for i in cells} & set(inactive)):
        print(f"WARNING: incident cell {cell_id} has status "
              f"'{inactive[cell_id]}' (still counted)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())