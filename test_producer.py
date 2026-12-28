"""اختبارات المنتج دون مفتاح حقيقي أو اتصال بخادم Kafka."""

import io
import json
import unittest
from contextlib import redirect_stderr, redirect_stdout
from types import SimpleNamespace
from unittest.mock import Mock, patch

import producer


class ProducerTests(unittest.TestCase):
    def setUp(self):
        self.client = self.enterContext(patch("producer.Producer")).return_value
        self.partition = SimpleNamespace(leader=1, error=None)
        topic = SimpleNamespace(error=None, partitions={0: self.partition})
        self.client.list_topics.return_value.topics = {"stock-quotes": topic}
        self.client.flush.return_value = 0
        self.key = self.enterContext(patch("producer.read_api_key", return_value="test-only"))
        self.fetch = self.enterContext(patch("producer.fetch_quote"))
        self.fetch.return_value = {"c": 150.25, "t": 1735830000}
        self.enterContext(patch("sys.argv", ["producer.py", " msft "]))
        self.out = self.enterContext(redirect_stdout(io.StringIO()))
        self.err = self.enterContext(redirect_stderr(io.StringIO()))

    def test_one_quote_one_acknowledged_record(self):
        def deliver(timeout):
            message = Mock()
            message.partition.return_value = 0
            message.offset.return_value = 17
            callback = self.client.produce.call_args.kwargs["on_delivery"]
            callback(None, message)
            return 0

        self.client.flush.side_effect = deliver
        self.assertEqual(producer.main(), 0)
        self.fetch.assert_called_once_with("MSFT", "test-only")
        self.client.produce.assert_called_once()
        sent = self.client.produce.call_args
        self.assertEqual(sent.args, ("stock-quotes",))
        self.assertEqual(sent.kwargs["key"], b"MSFT")
        self.assertEqual(json.loads(sent.kwargs["value"].decode("utf-8")), {
            "symbol": "MSFT", "price": 150.25,
            "quote_time_utc": "2025-01-02T15:00:00+00:00",
        })
        self.assertIn("partition=0 offset=17 key=MSFT", self.out.getvalue())
        self.assertNotIn("test-only", self.out.getvalue() + self.err.getvalue())

    def test_check_only(self):
        with patch("sys.argv", ["producer.py", "--check"]):
            self.assertEqual(producer.main(), 0)
        self.client.list_topics.assert_called_once()
        self.key.assert_not_called()
        self.fetch.assert_not_called()
        self.client.produce.assert_not_called()

    def test_missing_topic(self):
        self.client.list_topics.return_value.topics = {}
        self.assertEqual(producer.main(), 1)
        self.fetch.assert_not_called()
        self.client.produce.assert_not_called()

    def test_no_leader(self):
        self.partition.leader = -1
        self.assertEqual(producer.main(), 1)
        self.fetch.assert_not_called()

    def test_api_failure(self):
        self.fetch.side_effect = RuntimeError("HTTP 401")
        self.assertEqual(producer.main(), 1)
        self.client.produce.assert_not_called()

    def test_invalid_quote(self):
        self.fetch.return_value = {"c": 0, "t": 0}
        self.assertEqual(producer.main(), 1)
        self.client.produce.assert_not_called()

    def test_delivery_error(self):
        def fail(topic, key, value, on_delivery):
            on_delivery("broker rejected record", None)

        self.client.produce.side_effect = fail
        self.assertEqual(producer.main(), 1)
        self.assertNotIn("Delivered:", self.out.getvalue())
        self.assertIn("broker rejected record", self.err.getvalue())

    def test_timeout_or_missing_report(self):
        for count in (0, 1):
            with self.subTest(pending=count):
                self.client.flush.return_value = count
                self.assertEqual(producer.main(), 1)
                self.assertNotIn("Delivered:", self.out.getvalue())
