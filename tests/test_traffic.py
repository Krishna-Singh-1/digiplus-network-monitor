"""
Tests for analysis/traffic.py (standard library only).

Run from the project root:
    python -m unittest tests.test_traffic -v
"""

import contextlib
import io
import sqlite3
import tempfile
import unittest
from pathlib import Path

from analysis.traffic import (
    TrafficError,
    accumulate_traffic,
    bytes_to_gb,
    calculate_total_traffic,
    interval_traffic,
    main,
)
from pipeline.processor import CREATE_TABLE_SQL   # the REAL schema, not a copy

INSERT_SQL = ("INSERT INTO readings (cell_id, ts, ingest_seq, dl_bytes_total, prb_util, "
              "rrc_conn, drop_calls, call_attempts, avail_sec) "
              "VALUES (?, ?, ?, ?, 50.0, 10, 0, 20, 300)")


def ts(hour, minute, day=7):
    """Timestamp text in the same format the processor stores."""
    return f"2026-12-{day:02d}T{hour:02d}:{minute:02d}:00Z"


class TrafficTestCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.db_path = Path(self._tmp.name) / "test.db"

    def make_db(self, readings):
        """Create a DB from (cell_id, ts_text, counter) tuples, inserted IN THE
        ORDER GIVEN (so tests can insert out of chronological order)."""
        connection = sqlite3.connect(str(self.db_path))
        connection.execute(CREATE_TABLE_SQL)
        for seq, (cell_id, ts_text, counter) in enumerate(readings, start=1):
            connection.execute(INSERT_SQL, (cell_id, ts_text, seq, counter))
        connection.commit()
        connection.close()
        return self.db_path

    def total_bytes(self, readings):
        return calculate_total_traffic(self.make_db(readings)).total_bytes


class TestRuleR3(TrafficTestCase):
    def test_first_reading_contributes_zero(self):
        # Even a huge first counter adds nothing: there is no previous reading.
        self.assertEqual(self.total_bytes([("A", ts(0, 0), 123_456_789)]), 0)

    def test_normal_counter_increase(self):
        result = calculate_total_traffic(self.make_db([
            ("A", ts(0, 0), 100), ("A", ts(0, 5), 250), ("A", ts(0, 10), 400)]))
        self.assertEqual(result.total_bytes, 300)      # 0 + 150 + 150
        self.assertEqual(result.counter_resets, 0)

    def test_equal_counters_contribute_zero(self):
        self.assertEqual(self.total_bytes([("A", ts(0, 0), 500), ("A", ts(0, 5), 500)]), 0)

    def test_counter_reset_uses_current_value(self):
        result = calculate_total_traffic(self.make_db([
            ("A", ts(0, 0), 1000),
            ("A", ts(0, 5), 1500),   # +500
            ("A", ts(0, 10), 200),   # reset: counts 200 (NOT 200-1500)
            ("A", ts(0, 15), 700),   # +500
        ]))
        self.assertEqual(result.total_bytes, 500 + 200 + 500)
        self.assertEqual(result.counter_resets, 1)

    def test_reset_to_zero_contributes_zero(self):
        self.assertEqual(self.total_bytes([("A", ts(0, 0), 1000), ("A", ts(0, 5), 0)]), 0)

    def test_interval_traffic_function_directly(self):
        self.assertEqual(interval_traffic(100, 160), 60)
        self.assertEqual(interval_traffic(100, 100), 0)
        self.assertEqual(interval_traffic(100, 30), 30)


class TestPerCellAndOrdering(TrafficTestCase):
    def test_cells_have_independent_previous_counters(self):
        # Rows are interleaved on purpose. If the previous counter leaked
        # between cells, B's first reading (5000) would look like a reset of A.
        result = calculate_total_traffic(self.make_db([
            ("A", ts(0, 0), 100), ("B", ts(0, 0), 5000),
            ("A", ts(0, 5), 200), ("B", ts(0, 5), 5100),
        ]))
        self.assertEqual(result.total_bytes, 100 + 100)
        self.assertEqual(result.cells, 2)
        self.assertEqual(result.counter_resets, 0)

    def test_readings_are_processed_in_chronological_order(self):
        # Inserted newest-first. In insertion order the answer would be 250;
        # in time order it is 150 + 350 = 500.
        total = self.total_bytes([
            ("A", ts(0, 10), 600),
            ("A", ts(0, 0), 100),
            ("A", ts(0, 5), 250),
        ])
        self.assertEqual(total, 500)

    def test_ordering_across_midnight(self):
        total = self.total_bytes([
            ("A", ts(0, 0, day=8), 300),      # 2026-12-08, inserted first
            ("A", ts(23, 55, day=7), 200),
            ("A", ts(23, 50, day=7), 100),
        ])
        self.assertEqual(total, 100 + 100)

    def test_total_sums_across_cells(self):
        total = self.total_bytes([
            ("A", ts(0, 0), 0), ("A", ts(0, 5), 1000),
            ("B", ts(0, 0), 0), ("B", ts(0, 5), 2000),
            ("C", ts(0, 0), 7), ("C", ts(0, 5), 3),      # reset: +3
        ])
        self.assertEqual(total, 1000 + 2000 + 3)


class TestUnitsAndEdges(TrafficTestCase):
    def test_conversion_to_decimal_gb(self):
        result = calculate_total_traffic(self.make_db([
            ("A", ts(0, 0), 0), ("A", ts(0, 5), 2_500_000_000)]))
        self.assertEqual(result.total_bytes, 2_500_000_000)
        self.assertEqual(result.total_gb, 2.5)
        # Decimal GB, not GiB: 1e9 bytes is exactly 1 GB.
        self.assertEqual(bytes_to_gb(1_000_000_000), 1.0)
        self.assertNotEqual(bytes_to_gb(2 ** 30), 1.0)

    def test_total_is_accumulated_as_exact_integer(self):
        # 2**53 + 1 cannot be held exactly by a float; an int keeps it exact.
        big = 2 ** 53 + 1
        result = calculate_total_traffic(self.make_db([
            ("A", ts(0, 0), 0), ("A", ts(0, 5), big)]))
        self.assertIsInstance(result.total_bytes, int)
        self.assertEqual(result.total_bytes, big)

    def test_empty_database(self):
        result = calculate_total_traffic(self.make_db([]))
        self.assertEqual(result.total_bytes, 0)
        self.assertEqual(result.total_gb, 0.0)
        self.assertEqual(result.cells, 0)
        self.assertEqual(result.readings, 0)

    def test_one_reading_per_cell(self):
        result = calculate_total_traffic(self.make_db([
            ("A", ts(0, 0), 111), ("B", ts(0, 0), 222), ("C", ts(0, 0), 333)]))
        self.assertEqual(result.total_bytes, 0)
        self.assertEqual(result.cells, 3)
        self.assertEqual(result.readings, 3)

    def test_accumulate_traffic_works_on_a_plain_iterator(self):
        rows = iter([("A", 10), ("A", 15), ("B", 100), ("B", 90)])
        result = accumulate_traffic(rows)
        self.assertEqual(result.total_bytes, 5 + 90)


class TestErrorsAndCli(TrafficTestCase):
    def test_missing_database_file(self):
        missing = Path(self._tmp.name) / "nope.db"
        with self.assertRaises(TrafficError):
            calculate_total_traffic(missing)
        self.assertFalse(missing.exists())      # must not create an empty file

    def test_database_without_readings_table(self):
        sqlite3.connect(str(self.db_path)).close()   # valid SQLite file, no tables
        with self.assertRaises(TrafficError):
            calculate_total_traffic(self.db_path)

    def test_command_line_output(self):
        self.make_db([("A", ts(0, 0), 0), ("A", ts(0, 5), 1_500_000_000)])
        buffer = io.StringIO()
        with contextlib.redirect_stdout(buffer):
            exit_code = main(["--db", str(self.db_path)])
        output = buffer.getvalue()
        self.assertEqual(exit_code, 0)
        self.assertIn("1,500,000,000 bytes", output)
        self.assertIn("1.500000 GB", output)

    def test_command_line_reports_missing_database(self):
        buffer = io.StringIO()
        with contextlib.redirect_stdout(buffer):
            exit_code = main(["--db", str(Path(self._tmp.name) / "nope.db")])
        self.assertEqual(exit_code, 1)
        self.assertIn("ERROR", buffer.getvalue())


if __name__ == "__main__":
    unittest.main()