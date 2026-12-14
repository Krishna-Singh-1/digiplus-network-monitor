"""Tests for detection.incidents (all data here is made up for testing)."""
import contextlib
import io
import os
import sqlite3
import tempfile
import unittest
from datetime import datetime, timedelta, timezone

from detection.incidents import (TS_FORMAT, CellIncident, SiteIncident,
                                 detect_cell_incidents, is_planned, load_windows,
                                 main,
                                 merge_site_incidents)
from pipeline.processor import CREATE_TABLE_SQL

BASE = datetime(2026, 12, 7, tzinfo=timezone.utc)
SITES = {"A-1": "A", "A-2": "A", "A-3": "A", "B-1": "B"}


def at(minutes):
    return BASE + timedelta(minutes=minutes)


class IncidentTests(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)
        self.db = os.path.join(self.folder.name, "test.db")

    def build(self, readings):
        """readings: list of (cell_id, minute, avail_sec)."""
        con = sqlite3.connect(self.db)
        con.execute(CREATE_TABLE_SQL)
        con.executemany(
            "INSERT INTO readings (cell_id, ts, ingest_seq, dl_bytes_total,"
            " prb_util, rrc_conn, drop_calls, call_attempts, avail_sec)"
            " VALUES (?, ?, ?, 0, NULL, 0, 0, 0, ?)",
            [(c, at(m).strftime(TS_FORMAT), n, a)
             for n, (c, m, a) in enumerate(readings)])
        con.commit()
        con.close()
        return detect_cell_incidents(self.db)

    def test_single_down_interval_is_ignored(self):
        self.assertEqual(self.build([("A-1", 0, 0), ("A-1", 5, 300)]), [])

    def test_two_down_intervals_no_longer_count(self):
        self.assertEqual(self.build([("A-1", 0, 0), ("A-1", 5, 0)]), [])
        self.assertEqual(detect_cell_incidents(self.db, 2),
                         [CellIncident("A-1", at(0), at(10))])

    def test_three_down_intervals_form_one_incident(self):
        self.assertEqual(self.build([("A-1", m, 0) for m in (0, 5, 10)]),
                         [CellIncident("A-1", at(0), at(15))])

    def test_four_down_intervals_stay_one_incident(self):
        self.assertEqual(self.build([("A-1", m, 0) for m in (0, 5, 10, 15)]),
                         [CellIncident("A-1", at(0), at(20))])

    def test_missing_reading_breaks_sequence(self):
        self.assertEqual(self.build([("A-1", m, 0) for m in (0, 5, 15, 20)]), [])

    def test_non_down_reading_breaks_sequence(self):
        # avail_sec == 1 is not down (R4).
        rows = [("A-1", 0, 0), ("A-1", 5, 0), ("A-1", 10, 1),
                ("A-1", 15, 0), ("A-1", 20, 0)]
        self.assertEqual(self.build(rows), [])

    def test_cells_are_not_joined(self):
        self.assertEqual(self.build([("A-1", 0, 0), ("A-2", 5, 0)]), [])

    def test_overlapping_same_site_merge(self):
        cells = [CellIncident("A-1", at(0), at(15)),
                 CellIncident("A-2", at(10), at(25)),
                 CellIncident("A-3", at(20), at(30))]
        self.assertEqual(merge_site_incidents(cells, SITES),
                         [SiteIncident("A", at(0), at(30),
                                       ("A-1", "A-2", "A-3"))])

    def test_non_overlapping_and_touching_stay_separate(self):
        for second_start in (10, 30):
            cells = [CellIncident("A-1", at(0), at(10)),
                     CellIncident("A-2", at(second_start), at(second_start + 10))]
            self.assertEqual(len(merge_site_incidents(cells, SITES)), 2)

    def test_different_sites_never_merge(self):
        cells = [CellIncident("A-1", at(0), at(10)),
                 CellIncident("B-1", at(0), at(10))]
        self.assertEqual(len(merge_site_incidents(cells, SITES)), 2)

    def test_maintenance_containment_and_boundaries(self):
        incident = SiteIncident("A", at(10), at(20), ("A-1",))
        cases = [((10, 20), True), ((5, 25), True), ((15, 30), False),
                 ((0, 15), False), ((20, 30), False), ((0, 10), False)]
        for (start, end), expected in cases:
            with self.subTest(window=(start, end)):
                windows = {"A": [(at(start), at(end))]}
                self.assertEqual(is_planned(incident, windows), expected)
        self.assertFalse(is_planned(incident, {"B": [(at(0), at(60))]}))

    def run_cli(self, *args):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            code = main(["--db", self.db, *args])
        return code, output.getvalue()

    def write(self, name, text):
        path = os.path.join(self.folder.name, name)
        with open(path, "w", encoding="utf-8") as handle:
            handle.write(text)
        return path

    def test_cli_full_report(self):
        self.build([(c, m, 0) for c in ("A-1", "B-1") for m in (0, 5, 10)])
        sites = self.write("s.csv", "cell_id,site_id\nA-1,A\nB-1,B\n")
        windows = self.write(
            "m.csv", "site_id,start_ist,end_ist\n"
                     "A,2026-12-07 05:30,2026-12-07 05:45\n")
        code, text = self.run_cli("--sites", sites, "--maintenance", windows)
        self.assertEqual(code, 0)
        self.assertIn("Unplanned incidents:        1", text)
        self.assertIn("B  2026-12-07T00:00:00Z", text)

    def test_ist_converted_to_utc(self):
        path = self.write("m.csv", "site_id,start_ist,end_ist\n"
                                   "A,2026-12-08 03:00,2026-12-08 05:00\n")
        start, end = load_windows(path)["A"][0]
        self.assertEqual(start.strftime(TS_FORMAT), "2026-12-07T21:30:00Z")
        self.assertEqual(end.strftime(TS_FORMAT), "2026-12-07T23:30:00Z")

    def test_cli_without_metadata_gives_no_answer(self):
        self.build([("A-1", m, 0) for m in (0, 5, 10)])
        code, text = self.run_cli()
        self.assertEqual(code, 2)
        self.assertIn("Cell-level incidents:       1", text)
        self.assertNotIn("Unplanned incidents:", text)


if __name__ == "__main__":
    unittest.main()