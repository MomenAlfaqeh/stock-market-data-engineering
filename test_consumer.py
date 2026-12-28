"""اختبارات محلية لا تغيّر مواضع أي مجموعة في Kafka."""

from contextlib import redirect_stderr, redirect_stdout
import io
import json
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

from confluent_kafka import KafkaError, KafkaException, TopicPartition

import consumer


class ConsumerTests(unittest.TestCase):
    def setUp(self):
        self.out = self.enterContext(redirect_stdout(io.StringIO()))
        self.enterContext(redirect_stderr(io.StringIO()))
        self.client = Mock()
        self.message = Mock()
        self.event = {
            "symbol": "MSFT", "price": 410.50,
            "quote_time_utc": "2026-12-24T21:00:00+00:00",
        }
        self.message.error.return_value = None
        self.message.topic.return_value = "stock-quotes"
        self.message.partition.return_value = 0
        self.message.offset.return_value = 1
        self.message.key.return_value = b"MSFT"
        self.message.value.return_value = json.dumps(self.event).encode()
        self.client.poll.return_value = self.message
        self.client.commit.return_value = [TopicPartition("stock-quotes", 0, 2)]

    def read_one(self, preview=False):
        consumer.consume(self.client, limit=1, preview=preview, idle_seconds=5)

    def test_commit_follows_processing_and_is_synchronous(self):
        self.assertFalse(consumer.CONFIG["enable.auto.commit"])
        self.assertFalse(consumer.CONFIG["enable.auto.offset.store"])
        self.client.poll.side_effect = [None, self.message]

        def handle(event):
            self.assertEqual(event, self.event)
            self.client.commit.assert_not_called()

        with patch("consumer.process_quote", side_effect=handle) as process:
            self.read_one()
        self.client.subscribe.assert_called_once_with(["stock-quotes"])
        process.assert_called_once_with(self.event)
        self.client.commit.assert_called_once_with(message=self.message, asynchronous=False)
        self.assertIn("Committed next_offset=2", self.out.getvalue())

    def test_preview_never_commits(self):
        self.read_one(preview=True)
        self.client.commit.assert_not_called()
        self.assertIn("MSFT", self.out.getvalue())

    def test_invalid_messages_do_not_advance(self):
        for value in (None, b"\xff", b"bad JSON", b"[]", b'{"symbol":"AAPL"}'):
            with self.subTest(value=value):
                self.message.value.return_value = value
                with self.assertRaises(ValueError):
                    self.read_one()
        self.client.commit.assert_not_called()

    def test_invalid_quote_fields_do_not_advance(self):
        for changes in ({"symbol": "AAPL"}, {"price": 0}, {"price": True},
                        {"price": float("nan")}, {"quote_time_utc": "2026-12-24"}):
            with self.subTest(changes=changes):
                self.message.value.return_value = json.dumps({**self.event, **changes}).encode()
                with self.assertRaises(ValueError):
                    self.read_one()
        self.client.commit.assert_not_called()

    def test_processing_failure_stops_before_commit(self):
        with patch("consumer.process_quote", side_effect=OSError("write failed")):
            with self.assertRaises(OSError):
                consumer.consume(self.client, 2, False, 5)
        self.client.poll.assert_called_once()
        self.client.commit.assert_not_called()

    def test_failed_commit_is_not_reported_as_success(self):
        result = SimpleNamespace(error=KafkaError(KafkaError._TIMED_OUT))
        self.client.commit.return_value = [result]
        with self.assertRaises(KafkaException):
            self.read_one()
        self.assertNotIn("Committed", self.out.getvalue())

    def test_unexpected_commit_position(self):
        self.client.commit.return_value = [TopicPartition("stock-quotes", 0, 3)]
        with self.assertRaises(RuntimeError):
            self.read_one()
        self.assertNotIn("Committed", self.out.getvalue())

    def test_poll_error(self):
        self.message.error.return_value = KafkaError(KafkaError._TRANSPORT)
        with self.assertRaises(KafkaException):
            self.read_one()
        self.client.commit.assert_not_called()

    def test_keyboard_interrupt_closes_without_commit(self):
        with patch("sys.argv", ["consumer.py"]), \
             patch("consumer.Consumer", return_value=self.client), \
             patch("consumer.process_quote", side_effect=KeyboardInterrupt):
            self.assertEqual(consumer.main(), 130)
        self.client.close.assert_called_once()
        self.client.commit.assert_not_called()

    def test_idle_exit(self):
        self.client.poll.return_value = None
        with patch("consumer.monotonic", side_effect=[0, 0, 6]):
            self.read_one()
        self.client.poll.assert_called_once()
        self.client.commit.assert_not_called()
        self.assertIn("Processed 0/1", self.out.getvalue())

    def test_read_only_status(self):
        self.client.list_topics.return_value.topics = {
            "stock-quotes": SimpleNamespace(error=None, partitions={0: None})
        }
        self.client.get_watermark_offsets.return_value = (0, 2)
        self.client.committed.return_value = [TopicPartition("stock-quotes", 0, 1)]
        consumer.show_status(self.client)
        self.assertIn("committed=1 lag=1", self.out.getvalue())
        self.client.subscribe.assert_not_called()
        self.client.commit.assert_not_called()
