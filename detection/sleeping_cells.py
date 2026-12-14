"""A5: sleeping cell detection.

A cell is flagged when, on day 2, it is fully available but carries a tiny
fraction of what it carried at the same time of day on day 1, for a
sustained period.

Traffic is only measured between readings exactly 5 minutes apart. A missing
reading (or a cell's first reading) gives "unknown" traffic, never zero.
"""
import argparse
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from itertools import groupby
from statistics import median
from typing import Dict, Iterable, Iterator, List, Optional, Tuple

from analysis.traffic import (TrafficError, interval_traffic,
                              open_database_readonly)

DEFAULT_DB_PATH = "data/kpi_readings.db"
TS_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
SLOTS_PER_DAY = 288
FULL_AVAILABILITY = 300   # seconds: the whole interval was available
QUIET_RATIO = 0.10        # "little traffic": at most 10% of normal
ACTIVE_FLOOR = 0.25       # normal slot must be >= 25% of the cell's median
SMOOTHING = 2             # baseline = median of day-1 slots +/- 10 minutes
MIN_QUIET_SLOTS = 6       # sustained: at least 30 minutes of quiet readings
MAX_UNKNOWN_GAP = 2       # one missing reading makes 2 slots unknown

# (day number 0/1, slot 0..287) -> (traffic or None, avail_sec)
Slots = Dict[Tuple[int, int], Tuple[Optional[int], int]]


class SleepingCellError(Exception):
    """Raised when the database cannot be used."""


@dataclass(frozen=True)
class SleepingPeriod:
    cell_id: str
    first_slot: int
    last_slot: int
    quiet_slots: int
    baseline_bytes: float
    observed_bytes: int

    @property
    def reduction(self) -> float:
        return 100 * (1 - self.observed_bytes / self.baseline_bytes)

    @property
    def confidence(self) -> str:
        strong = self.quiet_slots >= 12 and self.reduction >= 95
        return "HIGH" if strong else "MEDIUM"


def build_slots(rows: Iterable[Tuple[str, str, int, int]],
                first_day: datetime) -> Slots:
    """Turn one cell's readings (sorted by time) into per-slot traffic."""
    slots: Slots = {}
    previous = None
    for _, ts_text, counter, avail in rows:
        ts = datetime.strptime(ts_text, TS_FORMAT).replace(tzinfo=timezone.utc)
        traffic = None
        if previous and ts - previous[0] == timedelta(minutes=5):
            traffic = interval_traffic(previous[1], counter)
        previous = (ts, counter)
        day = (ts - first_day).days
        if day in (0, 1):
            slot = (ts.hour * 60 + ts.minute) // 5
            slots[(day, slot)] = (traffic, avail)
    return slots


def find_periods(cell_id: str, slots: Slots, ratio: float = QUIET_RATIO,
                 min_slots: int = MIN_QUIET_SLOTS) -> Iterator[SleepingPeriod]:
    """Compare day 2 with day 1 and yield sustained quiet periods."""
    day1 = {slot: traffic for (day, slot), (traffic, avail) in slots.items()
            if day == 0 and traffic is not None and avail == FULL_AVAILABILITY}
    if not day1:
        return
    floor = ACTIVE_FLOOR * median(day1.values())

    run: List[Tuple[int, float, int]] = []  # (slot, normal, observed)
    unknown = 0
    for slot in range(SLOTS_PER_DAY + 1):  # the extra slot closes the last run
        traffic, avail = slots.get((1, slot), (None, None))
        nearby = [day1[s] for s in range(slot - SMOOTHING, slot + SMOOTHING + 1)
                  if s in day1]
        normal = median(nearby) if nearby else None
        available = avail == FULL_AVAILABILITY

        if slot < SLOTS_PER_DAY and (avail is None or available) \
                and (traffic is None or normal is None):
            unknown += 1          # no evidence either way
            if unknown <= MAX_UNKNOWN_GAP:
                continue
        elif (available and traffic is not None and normal is not None
                and normal > 0 and normal >= floor
                and traffic <= ratio * normal):
            run.append((slot, normal, traffic))
            unknown = 0
            continue

        # Normal traffic, unavailable, long gap or end of day: close the run.
        if len(run) >= min_slots:
            yield SleepingPeriod(cell_id, run[0][0], run[-1][0], len(run),
                                 sum(r[1] for r in run), sum(r[2] for r in run))
        run, unknown = [], 0


def detect(db_path: str, settings: List[Tuple[float, int]]
           ) -> Tuple[datetime, List[List[SleepingPeriod]]]:
    """Return day 2 and one result list per (ratio, min_slots) setting.

    Only one cell's readings are held in memory at a time.
    """
    results: List[List[SleepingPeriod]] = [[] for _ in settings]
    try:
        connection = open_database_readonly(db_path)
        try:
            first = connection.execute("SELECT MIN(ts) FROM readings").fetchone()[0]
            if first is None:
                raise SleepingCellError("The database has no readings")
            first_day = datetime.strptime(first[:10], "%Y-%m-%d").replace(
                tzinfo=timezone.utc)
            cursor = connection.execute(
                "SELECT cell_id, ts, dl_bytes_total, avail_sec "
                "FROM readings ORDER BY cell_id, ts")
            for cell_id, rows in groupby(cursor, key=lambda r: r[0]):
                slots = build_slots(rows, first_day)
                for found, (ratio, min_slots) in zip(results, settings):
                    found.extend(find_periods(cell_id, slots, ratio, min_slots))
        finally:
            connection.close()
    except (sqlite3.Error, TrafficError) as error:
        raise SleepingCellError(str(error)) from error
    return first_day + timedelta(days=1), results


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="A5 sleeping cell detection")
    parser.add_argument("--db", default=DEFAULT_DB_PATH)
    args = parser.parse_args(argv)

    ratios, lengths = (0.05, 0.10, 0.20, 0.30), (3, 6, 12)
    grid = [(r, n) for r in ratios for n in lengths]
    try:
        day2, results = detect(args.db, grid)
    except SleepingCellError as error:
        print(f"Error: {error}")
        return 1
    periods = results[grid.index((QUIET_RATIO, MIN_QUIET_SLOTS))]
    cells = sorted({p.cell_id for p in periods})

    print(f"Sleeping cells ({len(cells)}): {', '.join(cells) or 'none'}")
    for p in periods:
        start = day2 + timedelta(minutes=5 * p.first_slot)
        end = day2 + timedelta(minutes=5 * p.last_slot)
        print(f"\n{p.cell_id}  [{p.confidence}]")
        print(f"  Readings:        {start:{TS_FORMAT}} to {end:{TS_FORMAT}}")
        print(f"  Day-1 baseline:  {p.baseline_bytes:,.0f} bytes")
        print(f"  Day-2 observed:  {p.observed_bytes:,} bytes")
        print(f"  Reduction:       {p.reduction:.2f}%")
        print(f"  Evidence:        {p.quiet_slots} quiet readings, each with "
              f"avail_sec={FULL_AVAILABILITY} and at most "
              f"{QUIET_RATIO:.0%} of normal for that time")

    print("\nThreshold sensitivity (number of cells flagged)")
    print("ratio  " + "".join(f"{n:>4} slots" for n in lengths))
    for r in ratios:
        counts = [len({p.cell_id for p in results[grid.index((r, n))]})
                  for n in lengths]
        print(f"{r:>5.0%}  " + "".join(f"{c:>10}" for c in counts))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())