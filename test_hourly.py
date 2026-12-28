"""Offline checks for the automatic run. No credentials, live quotes or Docker required."""
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

import hourly
from pipeline import market_capture as capture


def utc(value):
    return datetime.fromisoformat(value).replace(tzinfo=timezone.utc)


def slots(day):
    return [hour for hour in range(24) if hourly.market_slot(utc(f"{day}T{hour:02d}:30"))]


class Hours(TestCase):
    def test_winter_and_daylight_time(self):
        self.assertEqual(slots("2026-12-28"), list(range(14, 21)))
        self.assertEqual(slots("2027-03-12"), list(range(14, 21)))
        self.assertEqual(slots("2027-03-15"), list(range(13, 20)))
        self.assertEqual(slots("2027-11-08"), list(range(14, 21)))

    def test_weekend_and_holidays(self):
        for day in ("2026-12-26", "2027-01-01", "2027-03-26", "2027-07-05", "2027-12-24"):
            with self.subTest(day=day):
                self.assertEqual(slots(day), [])

    def test_half_days(self):
        self.assertEqual(slots("2026-12-24"), [14, 15, 16, 17])
        self.assertEqual(slots("2027-11-26"), [14, 15, 16, 17])
        self.assertEqual(slots("2028-07-03"), [13, 14, 15, 16])

    def test_bounded_start_window(self):
        self.assertIsNone(hourly.market_slot(utc("2026-12-28T14:29")))
        self.assertEqual(hourly.market_slot(utc("2026-12-28T14:44")), utc("2026-12-28T14:30"))
        self.assertIsNone(hourly.market_slot(utc("2026-12-28T14:45")))
        self.assertIsNone(hourly.market_slot(utc("2026-12-28T21:00")))

    def test_skip_closed_and_duplicate_before_docker(self):
        with TemporaryDirectory() as tmp, patch.object(hourly, "RUN", Path(tmp)), patch.object(hourly, "launch") as launch:
            with patch.object(hourly, "now", return_value=utc("2026-12-26T15:30")):
                self.assertEqual(hourly.main(), 0)
            slot = utc("2026-12-28T15:30")
            (Path(tmp) / "last_slot.txt").write_text(slot.isoformat())
            with patch.object(hourly, "now", return_value=slot):
                self.assertEqual(hourly.main(), 0)
            launch.assert_not_called()


class Capture(TestCase):
    def setUp(self):
        self.fetch = self.enterContext(patch.object(capture, "fetch_quote", return_value={"c": 100, "t": 1798468200}))
        self.enterContext(patch.object(capture, "sleep"))
        self.enterContext(patch.object(capture, "time", return_value=100))

    def test_symbols(self):
        events = capture.collect("test", 101)
        self.assertEqual([e["symbol"] for e in events], ["AAPL", "MSFT", "TSLA", "NVDA"])
        self.assertEqual(self.fetch.call_count, 4)
        self.assertTrue(all(set(e) == {"symbol", "quote_time_utc", "price"} for e in events))

    def test_expired_skips_api(self):
        with self.assertRaises(RuntimeError):
            capture.collect("test", 100)
        self.fetch.assert_not_called()

    def test_invalid_response_stops_batch(self):
        self.fetch.side_effect = [{"c": 100, "t": 1798468200}, {"c": 0, "t": 0}]
        with self.assertRaises(ValueError):
            capture.collect("test", 101)
        self.assertEqual(self.fetch.call_count, 2)
