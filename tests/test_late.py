"""Tests for the change request: late rows, A6 and A7."""
import os
import sqlite3
import tempfile
import unittest

from analysis.traffic import calculate_total_traffic
from detection.incidents import detect_cell_incidents, merge_site_incidents
from pipeline.apply_late import apply_late, backup_path_for
from pipeline.processor import process_file

HEADER = ("ingest_seq,ts,cell_id,dl_bytes_total,prb_util,rrc_conn,"
          "drop_calls,call_attempts,avail_sec\n")


def row(seq, minute, total, avail=300, cell="A-1"):
    return f"{seq},2026-12-07T00:{minute:02d}:00Z,{cell},{total},10.0,1,0,1,{avail}\n"


class LateDataTests(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)
        self.db = os.path.join(self.folder.name, "test.db")

    def csv(self, name, rows):
        path = os.path.join(self.folder.name, name)
        with open(path, "w", encoding="utf-8") as handle:
            handle.write(HEADER + "".join(rows))
        return path

    def load(self, rows):
        process_file(self.csv("base.csv", rows), self.db)

    def late(self, rows):
        return apply_late(self.csv("late.csv", rows), self.db)

    def value(self, minute):
        con = sqlite3.connect(self.db)
        try:
            return con.execute(
                "SELECT dl_bytes_total FROM readings WHERE ts = ?",
                (f"2026-12-07T00:{minute:02d}:00Z",)).fetchone()[0]
        finally:
            con.close()

    def test_fills_missing_interval_and_preserves_others(self):
        self.load([row(1, 0, 100), row(2, 10, 300)])
        result = self.late([row(3, 5, 200)])
        self.assertEqual((result["inserted"], result["replaced"],
                          result["after"], result["lost"]), (1, 0, 3, 0))
        self.assertEqual((self.value(0), self.value(10)), (100, 300))
        self.assertTrue(os.path.exists(backup_path_for(self.db)))

    def test_higher_sequence_replaces_and_updates_traffic(self):
        self.load([row(1, 0, 100), row(2, 5, 200)])
        self.assertEqual(calculate_total_traffic(self.db).total_bytes, 100)
        result = self.late([row(9, 5, 500)])
        self.assertEqual(result["replaced"], 1)
        self.assertEqual(calculate_total_traffic(self.db).total_bytes, 400)

    def test_lower_sequence_is_ignored(self):
        self.load([row(5, 0, 100)])
        result = self.late([row(1, 0, 999)])
        self.assertEqual((result["ignored"], result["replaced"]), (1, 0))
        self.assertEqual(self.value(0), 100)

    def test_second_run_changes_nothing(self):
        self.load([row(1, 0, 100)])
        self.late([row(2, 5, 200)])
        with self.assertRaises(RuntimeError):
            self.late([row(3, 10, 300)])

    def test_late_row_changes_incident_count(self):
        self.load([row(1, 0, 0, 0), row(2, 5, 0, 0)])
        self.assertEqual(detect_cell_incidents(self.db), [])
        self.late([row(3, 10, 0, 0)])
        incidents = detect_cell_incidents(self.db)
        self.assertEqual(len(merge_site_incidents(incidents, {"A-1": "A"})), 1)


if __name__ == "__main__":
    unittest.main()