"""Exercise the notebook's query and thresholds locally without a Databricks account."""
import sqlite3
import unittest
from datetime import date, timedelta
from pathlib import Path
from runpy import run_path

monitor = run_path(str(Path(__file__).resolve().parents[1] /
                       "src/monitoring/validate_trade_completeness.py"))["validate_trade_completeness"]
DAY = "2026-11-30"


class LocalSession:
    def __init__(self):
        self.db = sqlite3.connect(":memory:")
        self.db.row_factory = sqlite3.Row
        self.db.execute("CREATE TABLE trades (trade_date TEXT)")

    def load(self, offset, count):
        day = (date.fromisoformat(DAY) + timedelta(days=offset)).isoformat()
        self.db.executemany("INSERT INTO trades VALUES (?)", [(day,)] * count)

    def sql(self, query):
        # SQLite uses ISO strings in place of Spark DATE literals.
        query = query.replace("genie_zeroops.financial_dataops.bronze_trades", "trades")
        self.rows = self.db.execute(query.replace("DATE '", "'")).fetchall()
        return self

    def collect(self):
        return self.rows


class CompletenessTest(unittest.TestCase):
    def setUp(self):
        self.session = LocalSession()
        self.addCleanup(self.session.db.close)

    def test_recovery(self):
        for offset in range(-7, 0):
            self.session.load(offset, 10000)
        self.session.load(0, 1500)
        with self.assertRaisesRegex(ValueError, "Minimum Acceptable Volume=8,000 .*Actual Records=1,500"):
            monitor(self.session, DAY)
        self.session.load(0, 8500)
        self.assertEqual(monitor(self.session, DAY), (10000, 8000))

    def test_threshold_and_history_window(self):
        # Ignore a future day, the oldest day and gaps in trading dates.
        for offset, count in [(1, 1), (-12, 1), (-6, 10), (-5, 100), (-1, 11)]:
            self.session.load(offset, count)
        self.session.load(0, 8)
        with self.assertRaisesRegex(ValueError, "Minimum Acceptable Volume=9"):
            monitor(self.session, DAY, 3)
        self.session.load(0, 1)
        self.assertEqual(monitor(self.session, DAY, 3), (9, 9))

    def test_missing_day(self):
        self.session.load(-1, 10)
        with self.assertRaisesRegex(ValueError, "Actual Records=0"):
            monitor(self.session, DAY, 1)

    def test_short_history(self):
        self.session.load(0, 10)
        with self.assertRaisesRegex(ValueError, "Insufficient historical"):
            monitor(self.session, DAY)

    def test_even_history(self):
        self.session.load(-2, 10)
        self.session.load(-1, 11)
        self.session.load(0, 9)
        self.assertEqual(monitor(self.session, DAY, "2"), (9, 9))

    def test_invalid_parameters(self):
        for day, days, ratio in [("invalid", 7, .8), (DAY, 0, .8), (DAY, 366, .8),
                                 (DAY, 7, 0), (DAY, 7, 1.1), (DAY, 7, "NaN")]:
            with self.subTest(day=day, days=days, ratio=ratio), self.assertRaises(ValueError):
                monitor(self.session, day, days, ratio)


if __name__ == "__main__":
    unittest.main()
