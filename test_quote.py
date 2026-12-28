import unittest

from quote import normalize_quote


class QuoteTests(unittest.TestCase):
    def test_normalizes_symbol_and_converts_time_to_utc(self):
        raw = {"c": 150.25, "t": 1735830000, "pc": 148.75}
        self.assertEqual(normalize_quote(" aapl ", raw), {
            "symbol": "AAPL",
            "price": 150.25,
            "quote_time_utc": "2025-01-02T15:00:00+00:00",
        })

    def test_rejects_empty_symbol(self):
        with self.assertRaisesRegex(ValueError, "symbol"):
            normalize_quote("  ", {"c": 150, "t": 1735830000})

    def test_rejects_missing_price(self):
        with self.assertRaisesRegex(ValueError, "price"):
            normalize_quote("AAPL", {"error": "No data"})

    def test_rejects_bad_prices(self):
        for price in (0, -1, "150", None, True, float("nan"), float("inf")):
            with self.subTest(price=price), self.assertRaisesRegex(ValueError, "price"):
                normalize_quote("AAPL", {"c": price, "t": 1735830000})

    def test_rejects_bad_times_including_milliseconds(self):
        for timestamp in (None, 0, -1, "1735830000", 1735830000000):
            with self.subTest(timestamp=timestamp), self.assertRaisesRegex(ValueError, "in t"):
                normalize_quote("AAPL", {"c": 150, "t": timestamp})
