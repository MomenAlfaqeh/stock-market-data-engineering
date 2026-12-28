"""اختبارات محلية. نستبدل اتصال الشبكة برد نحدده في كل اختبار."""

import io
import json
import unittest
from contextlib import redirect_stderr, redirect_stdout
from unittest.mock import patch
from urllib.error import HTTPError, URLError

import fetch_quote


class FetchTests(unittest.TestCase):
    def setUp(self):
        self.open_url = self.enterContext(patch("fetch_quote.urlopen"))
        self.enterContext(patch.dict("os.environ", {"FINNHUB_API_KEY": "test-only"}))
        self.enterContext(patch("sys.argv", ["fetch_quote.py", " aapl ", "--explain"]))
        self.out = self.enterContext(redirect_stdout(io.StringIO()))
        self.err = self.enterContext(redirect_stderr(io.StringIO()))

    def test_one_request_and_normalized_output(self):
        self.open_url.return_value = io.BytesIO(b'{"c": 150.25, "t": 1735830000}')
        self.assertEqual(fetch_quote.main(), 0)
        self.open_url.assert_called_once()
        request = self.open_url.call_args.args[0]
        self.assertEqual(request.get_method(), "GET")
        self.assertEqual(request.full_url, "https://finnhub.io/api/v1/quote?symbol=AAPL")
        self.assertEqual(request.get_header("X-finnhub-token"), "test-only")
        self.assertEqual(self.open_url.call_args.kwargs["timeout"], 10)
        self.assertEqual(json.loads(self.out.getvalue()), {
            "symbol": "AAPL", "price": 150.25, "quote_time_utc": "2025-01-02T15:00:00+00:00",
        })
        self.assertIn("c=150.25  t=1735830000", self.err.getvalue())
        self.assertNotIn("test-only", self.err.getvalue())

    def test_hidden_prompt(self):
        with patch.dict("os.environ", {"FINNHUB_API_KEY": ""}), \
             patch("sys.stdin.isatty", return_value=True), \
             patch("getpass.getpass", return_value="  test-only  "):
            self.assertEqual(fetch_quote.read_api_key(), "test-only")

    def test_no_key_no_request(self):
        with patch.dict("os.environ", {"FINNHUB_API_KEY": ""}), \
             patch("sys.stdin.isatty", return_value=False):
            self.assertEqual(fetch_quote.main(), 1)
        self.open_url.assert_not_called()
        self.assertIn("Missing API key", self.err.getvalue())

    def test_http_errors(self):
        for status in (401, 403, 429, 503):
            with self.subTest(status=status):
                self.open_url.side_effect = HTTPError("url", status, "test-only", {}, None)
                self.assertEqual(fetch_quote.main(), 1)
                self.assertIn(f"HTTP {status}", self.err.getvalue())
                self.assertNotIn("test-only", self.err.getvalue())
                self.assertEqual(self.out.getvalue(), "")

    def test_network_errors(self):
        for error in (TimeoutError(), URLError("offline")):
            with self.subTest(error=error):
                self.open_url.side_effect = error
                with self.assertRaisesRegex(RuntimeError, "Network"):
                    fetch_quote.fetch_quote("AAPL", "test-only")

    def test_unexpected_response(self):
        for body in (b"not JSON", b"[]", b'{"error": "test-only"}'):
            with self.subTest(body=body):
                self.open_url.return_value = io.BytesIO(body)
                self.assertEqual(fetch_quote.main(), 1)
                self.assertEqual(self.out.getvalue(), "")
                self.assertNotIn("test-only", self.err.getvalue())

    def test_no_event_for_zero_price(self):
        self.open_url.return_value = io.BytesIO(b'{"c": 0, "t": 0}')
        self.assertEqual(fetch_quote.main(), 1)
        self.assertIn("positive price", self.err.getvalue())
        self.assertEqual(self.out.getvalue(), "")
