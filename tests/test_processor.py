"""
Tests for pipeline/processor.py (standard library only).

Run from the project root:
    python -m unittest tests.test_processor -v
"""

import random
import sqlite3
import tempfile
import unittest
from pathlib import Path

from pipeline.processor import MAX_LATE_SECONDS, process_file
from pipeline.reader import ReaderError

HEADER = "ingest_seq,ts,cell_id,dl_bytes_total,prb_util,rrc_conn,drop_calls,call_attempts,avail_sec"
DAY = "2026-12-07T"


def line(seq, hhmm, cell="A", dl=1000, prb="50.0", ts=None):
    """One CSV data line. hhmm like '00:05'; ts overrides the full timestamp."""
    timestamp = ts or f"{DAY}{hhmm}:00Z"
    return f"{seq},{timestamp},{cell},{dl},{prb},10,0,20,300"


class ProcessorTestCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.dir = Path(self._tmp.name)

    def write_csv(self, lines, name="in.csv"):
        path = self.dir / name
        path.write_text("\n".join([HEADER] + list(lines)) + "\n", encoding="utf-8")
        return path

    def run_pipeline(self, lines, db_name="out.db", **kwargs):
        csv_path = self.write_csv(lines)
        stats = process_file(csv_path, self.dir / db_name, **kwargs)
        return stats, self.dir / db_name

    @staticmethod
    def fetch_all(db_path):
        connection = sqlite3.connect(str(db_path))
        try:
            return connection.execute(
                "SELECT cell_id, ts, ingest_seq, dl_bytes_total, prb_util, rrc_conn, "
                "drop_calls, call_attempts, avail_sec FROM readings "
                "ORDER BY cell_id, ts").fetchall()
        finally:
            connection.close()


class TestDuplicates(ProcessorTestCase):
    def test_duplicates_are_counted_and_removed(self):
        stats, db = self.run_pipeline([
            line(1, "00:00", "A"),
            line(2, "00:05", "A"),
            line(3, "00:00", "A"),     # duplicate of seq 1
            line(4, "00:00", "B"),
        ])
        self.assertEqual(stats.valid_rows, 4)
        self.assertEqual(stats.unique_readings, 3)
        self.assertEqual(stats.duplicate_rows, 1)
        self.assertEqual(len(self.fetch_all(db)), 3)

    def test_highest_seq_wins_even_when_it_arrives_first(self):
        lines = [line(10, "00:00", dl=2000), line(5, "00:00", dl=1000)]
        # batch_size=1 -> duplicates sit in different batches (SQLite WHERE decides)
        # batch_size=100 -> duplicates in one batch (worker reduction decides)
        for batch_size in (1, 100):
            with self.subTest(batch_size=batch_size):
                stats, db = self.run_pipeline(lines, batch_size=batch_size)
                rows = self.fetch_all(db)
                self.assertEqual(len(rows), 1)
                self.assertEqual(rows[0][2], 10)       # ingest_seq
                self.assertEqual(rows[0][3], 2000)     # dl_bytes_total from seq 10
                self.assertEqual(stats.duplicate_rows, 1)

    def test_higher_seq_arriving_later_replaces_stored_row(self):
        stats, db = self.run_pipeline(
            [line(5, "00:00", dl=1000), line(10, "00:00", dl=2000)], batch_size=1)
        self.assertEqual(self.fetch_all(db)[0][2], 10)
        self.assertEqual(stats.replaced_readings, 1)
        self.assertEqual(stats.ignored_lower_seq, 0)

    def test_lower_seq_arriving_later_is_ignored(self):
        stats, _ = self.run_pipeline(
            [line(10, "00:00"), line(5, "00:00")], batch_size=1)
        self.assertEqual(stats.ignored_lower_seq, 1)
        self.assertEqual(stats.replaced_readings, 0)


class TestLateArrivals(ProcessorTestCase):
    def test_late_within_two_hours_is_accepted_and_late_duplicate_wins(self):
        stats, db = self.run_pipeline([
            line(1, "00:05", dl=100),
            line(2, "02:00", dl=500),   # moves the "newest interval" forward
            line(3, "00:05", dl=300),   # 1h55m late duplicate with higher seq
        ])
        rows = {(r[0], r[1]): r for r in self.fetch_all(db)}
        late_key = ("A", "2026-12-07T00:05:00Z")
        self.assertEqual(rows[late_key][2], 3)
        self.assertEqual(rows[late_key][3], 300)
        self.assertEqual(stats.late_rows, 1)
        self.assertEqual(stats.late_beyond_limit, 0)
        self.assertEqual(stats.unique_readings, 2)

    def test_exactly_two_hours_late_is_still_within_limit(self):
        stats, _ = self.run_pipeline([line(1, "02:00"), line(2, "00:00")])
        self.assertEqual(stats.late_rows, 1)
        self.assertEqual(stats.late_beyond_limit, 0)
        self.assertEqual(stats.max_lateness_seconds, MAX_LATE_SECONDS)

    def test_over_limit_accept_policy_keeps_and_flags(self):
        stats, db = self.run_pipeline([line(1, "03:00"), line(2, "00:00")])
        self.assertEqual(stats.late_beyond_limit, 1)
        self.assertEqual(stats.late_rejected, 0)
        self.assertEqual(len(self.fetch_all(db)), 2)
        self.assertTrue(any("WARNING" in text for text in stats.summary_lines()))

    def test_over_limit_reject_policy_drops_and_counts(self):
        stats, db = self.run_pipeline([line(1, "03:00"), line(2, "00:00")],
                                      late_policy="reject")
        self.assertEqual(stats.late_rejected, 1)
        self.assertEqual(stats.rows_processed, 1)
        self.assertEqual(len(self.fetch_all(db)), 1)
        self.assertEqual(stats.valid_rows, 2)      # it was valid; dropped by policy


class TestSQLite(ProcessorTestCase):
    def test_persistence_types_and_utc_text(self):
        _, db = self.run_pipeline([
            line(1, "00:00", prb=""),                                  # missing PRB
            line(2, "", ts="2026-12-07T05:35:00+05:30", cell="B"),     # non-UTC input
        ])
        # Open a brand-new connection: proves the data really was persisted.
        rows = {r[0]: r for r in self.fetch_all(db)}
        self.assertIsNone(rows["A"][4])                    # prb_util stays NULL, not 0
        self.assertEqual(rows["A"][1], "2026-12-07T00:00:00Z")
        self.assertEqual(rows["B"][1], "2026-12-07T00:05:00Z")   # converted to UTC
        self.assertIsInstance(rows["A"][2], int)

    def test_missing_prb_is_counted(self):
        stats, _ = self.run_pipeline([line(1, "00:00", prb=""), line(2, "00:05")])
        self.assertEqual(stats.missing_prb_values, 1)

    def test_reset_and_no_reset(self):
        lines = [line(1, "00:00"), line(2, "00:05")]
        csv_path = self.write_csv(lines)
        db = self.dir / "re.db"
        first = process_file(csv_path, db)
        again = process_file(csv_path, db)                  # reset=True -> same result
        self.assertEqual(first.unique_readings, again.unique_readings)
        self.assertEqual(again.duplicate_rows, 0)
        keep = process_file(csv_path, db, reset=False)      # same data on top
        self.assertEqual(keep.unique_readings, 2)           # nothing added
        self.assertEqual(keep.duplicate_rows, 2)            # both rows were repeats


class TestWorkers(ProcessorTestCase):
    def make_random_lines(self, count=3000, seed=42):
        rng = random.Random(seed)
        seqs = rng.sample(range(1, count * 10), count)      # unique, shuffled seqs
        lines = []
        for seq in seqs:
            cell = f"C{rng.randint(1, 20)}"
            minute = rng.randint(0, 49) * 5                 # 50 intervals
            hhmm = f"{minute // 60:02d}:{minute % 60:02d}"
            prb = "" if rng.random() < 0.05 else f"{rng.uniform(0, 100):.1f}"
            lines.append(line(seq, hhmm, cell, dl=rng.randint(0, 10**9), prb=prb))
        return lines

    @staticmethod
    def expected_rows(lines):
        """Independent reference answer: highest ingest_seq per (cell, ts)."""
        best = {}
        for text in lines:
            seq, ts, cell, dl, prb, rrc, drop, calls, avail = text.split(",")
            key = (cell, ts)
            if key not in best or int(seq) > best[key][2]:
                best[key] = (cell, ts, int(seq), int(dl),
                             float(prb) if prb else None,
                             int(rrc), int(drop), int(calls), int(avail))
        return sorted(best.values())

    def test_one_and_four_workers_give_identical_results(self):
        lines = self.make_random_lines()
        csv_path = self.write_csv(lines)
        stats_1 = process_file(csv_path, self.dir / "w1.db", workers=1, batch_size=200)
        stats_4 = process_file(csv_path, self.dir / "w4.db", workers=4, batch_size=200)

        self.assertEqual(stats_1.worker_count, 1)
        self.assertEqual(stats_4.worker_count, 4)
        self.assertEqual(self.fetch_all(self.dir / "w1.db"),
                         self.fetch_all(self.dir / "w4.db"))
        for name in ("rows_read", "valid_rows", "unique_readings", "duplicate_rows",
                     "collapsed_in_batch", "replaced_readings", "ignored_lower_seq",
                     "late_rows", "missing_prb_values", "batches"):
            self.assertEqual(getattr(stats_1, name), getattr(stats_4, name), name)

        # ...and both match an independent calculation.
        expected = self.expected_rows(lines)
        self.assertEqual(self.fetch_all(self.dir / "w4.db"), expected)
        self.assertEqual(stats_4.unique_readings, len(expected))
        self.assertEqual(stats_4.duplicate_rows, len(lines) - len(expected))

    def test_final_database_does_not_depend_on_batch_size(self):
        lines = self.make_random_lines(count=1500, seed=7)
        csv_path = self.write_csv(lines)
        results = []
        for index, batch_size in enumerate((1, 37, 5000)):
            db = self.dir / f"b{index}.db"
            stats = process_file(csv_path, db, workers=2, batch_size=batch_size)
            results.append((self.fetch_all(db), stats.unique_readings, stats.duplicate_rows))
        self.assertEqual(results[0], results[1])
        self.assertEqual(results[1], results[2])


class TestErrors(ProcessorTestCase):
    def test_bad_arguments(self):
        csv_path = self.write_csv([line(1, "00:00")])
        with self.assertRaises(ValueError):
            process_file(csv_path, self.dir / "x.db", workers=0)
        with self.assertRaises(ValueError):
            process_file(csv_path, self.dir / "x.db", batch_size=0)
        with self.assertRaises(ValueError):
            process_file(csv_path, self.dir / "x.db", late_policy="maybe")

    def test_missing_csv_raises_reader_error(self):
        with self.assertRaises(ReaderError):
            process_file(self.dir / "nope.csv", self.dir / "x.db")

    def test_invalid_rows_are_skipped_not_fatal(self):
        stats, db = self.run_pipeline([line(1, "00:00"), "garbage,row", line(2, "00:05")])
        self.assertEqual(stats.rows_read, 3)
        self.assertEqual(stats.invalid_rows, 1)
        self.assertEqual(len(self.fetch_all(db)), 2)


if __name__ == "__main__":
    unittest.main()
