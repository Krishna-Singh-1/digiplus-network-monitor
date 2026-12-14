"""Tests for detection.sleeping_cells (made-up data)."""
import contextlib
import io
import os
import sqlite3
import tempfile
import unittest
from datetime import datetime, timedelta, timezone

from detection.sleeping_cells import TS_FORMAT, detect, main
from pipeline.processor import CREATE_TABLE_SQL

BASE = datetime(2026, 12, 7, tzinfo=timezone.utc)
SLOTS = 40  # readings per day used in the tests


class SleepingCellTests(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)
        self.db = os.path.join(self.folder.name, "test.db")

    def run_detector(self, traffic=lambda day, slot: 1000, down=(),
                     missing=(), reset_at=None):
        """down/missing hold (day, slot) pairs."""
        rows, counter = [], 0
        for day in (0, 1):
            for slot in range(SLOTS):
                value = traffic(day, slot)
                counter += value
                if (day, slot) == reset_at:
                    counter = value
                if (day, slot) in missing:
                    continue
                ts = BASE + timedelta(days=day, minutes=5 * slot)
                rows.append(("A-1", ts.strftime(TS_FORMAT), len(rows), counter,
                             0 if (day, slot) in down else 300))
        con = sqlite3.connect(self.db)
        con.execute(CREATE_TABLE_SQL)
        con.executemany(
            "INSERT INTO readings (cell_id, ts, ingest_seq, dl_bytes_total,"
            " avail_sec, prb_util, rrc_conn, drop_calls, call_attempts)"
            " VALUES (?, ?, ?, ?, ?, NULL, 0, 0, 0)", rows)
        con.commit()
        con.close()
        return detect(self.db, [(0.10, 6)])[1][0]

    @staticmethod
    def asleep(day, slot):
        return 0 if day == 1 and 10 <= slot < 25 else 1000

    def test_sudden_sustained_silence_is_flagged(self):
        periods = self.run_detector(self.asleep)
        self.assertEqual(len(periods), 1)
        self.assertEqual((periods[0].first_slot, periods[0].last_slot), (10, 24))
        self.assertEqual(periods[0].observed_bytes, 0)
        self.assertEqual(periods[0].reduction, 100)

    def test_quiet_at_same_time_every_day_is_normal(self):
        result = self.run_detector(lambda d, s: 5 if 10 <= s < 25 else 1000)
        self.assertEqual(result, [])

    def test_down_cell_is_not_sleeping(self):
        down = {(1, s) for s in range(10, 25)}
        self.assertEqual(self.run_detector(self.asleep, down=down), [])

    def test_missing_readings_are_not_zero(self):
        missing = {(1, s) for s in range(10, 25)}
        self.assertEqual(self.run_detector(missing=missing), [])

    def test_one_missing_reading_does_not_split_a_period(self):
        periods = self.run_detector(self.asleep, missing={(1, 17)})
        self.assertEqual([p.quiet_slots for p in periods], [13])

    def test_small_variations_are_ignored(self):
        result = self.run_detector(lambda d, s: 800 if d == 1 else 1000)
        self.assertEqual(result, [])

    def test_counter_reset_is_not_silence(self):
        self.assertEqual(self.run_detector(reset_at=(1, 15)), [])

    def test_isolated_low_intervals_are_ignored(self):
        result = self.run_detector(
            lambda d, s: 0 if d == 1 and s % 4 == 0 else 1000)
        self.assertEqual(result, [])

    def test_cli_output(self):
        self.run_detector(self.asleep)
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            self.assertEqual(main(["--db", self.db]), 0)
        self.assertIn("Sleeping cells (1): A-1", output.getvalue())


if __name__ == "__main__":
    unittest.main()