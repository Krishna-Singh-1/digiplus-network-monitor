"""
Tests for analysis/prb.py (standard library only).

Run from the project root:
    python -m unittest tests.test_prb -v
"""

import contextlib
import io
import sqlite3
import tempfile
import unittest
from pathlib import Path

from analysis.prb import PrbError, calculate_mean_prb, main
from pipeline.processor import CREATE_TABLE_SQL   # the REAL schema, not a copy

INSERT_SQL = ("INSERT INTO readings (cell_id, ts, ingest_seq, dl_bytes_total, prb_util, "
              "rrc_conn, drop_calls, call_attempts, avail_sec) "
              "VALUES (?, ?, ?, 1000, ?, 10, 0, 20, 300)")


class PrbTestCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.db_path = Path(self._tmp.name) / "test.db"

    def make_db(self, prb_values):
        """Create a DB with one reading per value (None = missing PRB).
        Every row gets a unique (cell_id, ts) key."""
        connection = sqlite3.connect(str(self.db_path))
        connection.execute(CREATE_TABLE_SQL)
        for index, value in enumerate(prb_values, start=1):
            ts_text = f"2026-12-07T00:{index % 60:02d}:00Z"
            connection.execute(INSERT_SQL, (f"CELL{index}", ts_text, index, value))
        connection.commit()
        connection.close()
        return self.db_path

    def result_for(self, prb_values):
        return calculate_mean_prb(self.make_db(prb_values))


class TestMeanPrb(PrbTestCase):
    def test_normal_average(self):
        result = self.result_for([10.0, 20.0, 30.0, 40.0])
        self.assertAlmostEqual(result.mean_prb, 25.0)
        self.assertEqual(result.total_readings, 4)

    def test_null_values_are_excluded_not_treated_as_zero(self):
        result = self.result_for([10.0, None, 30.0])
        # Excluded: (10 + 30) / 2 = 20.  Treated as 0 it would be 13.33.
        self.assertAlmostEqual(result.mean_prb, 20.0)

    def test_all_values_missing(self):
        result = self.result_for([None, None, None])
        self.assertIsNone(result.mean_prb)
        self.assertEqual(result.total_readings, 3)
        self.assertEqual(result.valid_readings, 0)
        self.assertEqual(result.missing_readings, 3)

    def test_empty_database(self):
        result = self.result_for([])
        self.assertIsNone(result.mean_prb)
        self.assertEqual(result.total_readings, 0)
        self.assertEqual(result.valid_readings, 0)
        self.assertEqual(result.missing_readings, 0)

    def test_values_at_zero_and_one_hundred(self):
        result = self.result_for([0.0, 100.0])
        self.assertAlmostEqual(result.mean_prb, 50.0)
        # 0 is a real reading, not a missing one.
        self.assertEqual(result.valid_readings, 2)
        self.assertEqual(result.missing_readings, 0)

    def test_only_zero_is_valid_and_gives_mean_zero(self):
        result = self.result_for([0.0, None])
        self.assertEqual(result.mean_prb, 0.0)
        self.assertEqual(result.valid_readings, 1)
        self.assertEqual(result.missing_readings, 1)

    def test_valid_and_missing_counts(self):
        result = self.result_for([55.5, None, 12.25, None, None, 99.0])
        self.assertEqual(result.total_readings, 6)
        self.assertEqual(result.valid_readings, 3)
        self.assertEqual(result.missing_readings, 3)
        self.assertAlmostEqual(result.mean_prb, (55.5 + 12.25 + 99.0) / 3)


class TestErrorsAndCli(PrbTestCase):
    def test_missing_database_file(self):
        missing = Path(self._tmp.name) / "nope.db"
        with self.assertRaises(PrbError):
            calculate_mean_prb(missing)
        self.assertFalse(missing.exists())      # must not create an empty file

    def test_database_without_readings_table(self):
        sqlite3.connect(str(self.db_path)).close()
        with self.assertRaises(PrbError):
            calculate_mean_prb(self.db_path)

    def run_cli(self, db_path):
        buffer = io.StringIO()
        with contextlib.redirect_stdout(buffer):
            exit_code = main(["--db", str(db_path)])
        return exit_code, buffer.getvalue()

    def test_command_line_output(self):
        self.make_db([10.0, None, 30.0])
        exit_code, output = self.run_cli(self.db_path)
        self.assertEqual(exit_code, 0)
        self.assertIn("Total clean readings      : 3", output)
        self.assertIn("Readings with valid PRB   : 2", output)
        self.assertIn("Missing PRB readings      : 1", output)
        self.assertIn("20.000000 %", output)

    def test_command_line_when_no_valid_values(self):
        self.make_db([None])
        exit_code, output = self.run_cli(self.db_path)
        self.assertEqual(exit_code, 0)
        self.assertIn("n/a", output)

    def test_command_line_reports_missing_database(self):
        exit_code, output = self.run_cli(Path(self._tmp.name) / "nope.db")
        self.assertEqual(exit_code, 1)
        self.assertIn("ERROR", output)


if __name__ == "__main__":
    unittest.main()