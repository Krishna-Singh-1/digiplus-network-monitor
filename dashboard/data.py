"""Data access for the dashboard. All rules come from the existing modules."""
import csv
from contextlib import closing
from datetime import datetime, timedelta, timezone

from analysis.prb import calculate_mean_prb
from analysis.traffic import (calculate_total_traffic, interval_traffic,
                              open_database_readonly)
from detection.incidents import (detect_cell_incidents, is_planned,
                                 load_cell_sites, load_windows,
                                 merge_site_incidents)
from detection.sleeping_cells import (MIN_QUIET_SLOTS, QUIET_RATIO, TS_FORMAT,
                                      build_slots, detect)


def query(db_path, sql, params=()):
    with closing(open_database_readonly(db_path)) as connection:
        return connection.execute(sql, params).fetchall()


def overview(db_path):
    traffic = calculate_total_traffic(db_path)
    prb = calculate_mean_prb(db_path)
    return {"readings": prb.total_readings, "cells": traffic.cells,
            "total_gb": traffic.total_gb, "mean_prb": prb.mean_prb}


def incidents(db_path, cells_csv, maintenance_csv):
    """Site incidents with classification (current three-interval rule)."""
    merged = merge_site_incidents(detect_cell_incidents(db_path),
                                  load_cell_sites(cells_csv))
    windows = load_windows(maintenance_csv)
    return [{"Site": i.site_id,
             "Start (UTC)": i.start.strftime(TS_FORMAT),
             "End (UTC)": i.end.strftime(TS_FORMAT),
             "Affected cells": ", ".join(i.cells),
             "Classification": "Planned" if is_planned(i, windows)
             else "Unplanned"} for i in merged]


def sleeping(db_path):
    day2, results = detect(db_path, [(QUIET_RATIO, MIN_QUIET_SLOTS)])
    rows = []
    for p in results[0]:
        start = day2 + timedelta(minutes=5 * p.first_slot)
        end = day2 + timedelta(minutes=5 * p.last_slot)
        rows.append({
            "Cell": p.cell_id,
            "First quiet reading (UTC)": start.strftime(TS_FORMAT),
            "Last quiet reading (UTC)": end.strftime(TS_FORMAT),
            "Day-1 baseline (GB)": round(p.baseline_bytes / 1e9, 3),
            "Day-2 observed (GB)": round(p.observed_bytes / 1e9, 3),
            "Reduction (%)": round(p.reduction, 2),
            "Quiet readings": p.quiet_slots,
            "Availability": "300 s in every quiet reading",
            "Confidence": p.confidence})
    return rows


def cell_day_profile(db_path, cell_id):
    """Traffic (GB) per time of day for day 1 and day 2; None = unknown."""
    rows = query(db_path, "SELECT cell_id, ts, dl_bytes_total, avail_sec "
                          "FROM readings WHERE cell_id = ? ORDER BY ts",
                 (cell_id,))
    first = query(db_path, "SELECT MIN(ts) FROM readings")[0][0]
    first_day = datetime.strptime(first[:10], "%Y-%m-%d").replace(
        tzinfo=timezone.utc)
    slots = build_slots(rows, first_day)
    profile = []
    for day in (0, 1):
        values = [slots.get((day, s), (None, None))[0] for s in range(288)]
        profile.append([None if v is None else v / 1e9 for v in values])
    return profile


def timestamps(db_path):
    return [r[0] for r in query(db_path,
                                "SELECT DISTINCT ts FROM readings ORDER BY ts")]


def cell_info(db_path, cells_csv):
    """Every cell in the database and (if present) cells.csv."""
    info = {r[0]: {} for r in query(db_path,
                                    "SELECT DISTINCT cell_id FROM readings")}
    try:
        with open(cells_csv, newline="", encoding="utf-8-sig") as handle:
            for row in csv.DictReader(handle):
                info[row["cell_id"]] = row
    except (OSError, KeyError):
        pass
    return info


def snapshot(db_path, ts):
    """KPIs of every cell that reported at one timestamp."""
    before = (datetime.strptime(ts, TS_FORMAT)
              - timedelta(minutes=5)).strftime(TS_FORMAT)
    rows = query(db_path, "SELECT cell_id, ts, dl_bytes_total, prb_util, "
                          "rrc_conn, drop_calls, call_attempts, avail_sec "
                          "FROM readings WHERE ts IN (?, ?)", (before, ts))
    previous = {r[0]: r[2] for r in rows if r[1] == before}
    result = {}
    for cell, row_ts, counter, prb, rrc, drops, calls, avail in rows:
        if row_ts != ts:
            continue
        traffic = (interval_traffic(previous[cell], counter) / 1e9
                   if cell in previous else None)
        status = ("Down" if avail == 0 else
                  "Partially available" if avail < 300 else "Available")
        result[cell] = {"Status": status, "Availability (s)": avail,
                        "PRB (%)": prb, "Traffic (GB)": traffic,
                        "RRC connections": rrc, "Drop calls": drops,
                        "Call attempts": calls}
    return result