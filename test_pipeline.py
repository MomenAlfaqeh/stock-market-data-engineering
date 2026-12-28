"""Offline tests. All artificial records stay inside in-memory databases."""
from unittest import TestCase
from unittest.mock import Mock, patch
import json
import duckdb
from jinja2 import Environment, StrictUndefined
from minio.error import S3Error

from pipeline.batch import load, PROJECT
from pipeline.storage import object_name, save, validate
from sink import persist


def quote(n=0, price=100, hour=9):
    return dict(symbol="TEST", price=price, quote_time_utc=f"2025-01-02T{hour:02d}:00:00+00:00",
                topic="stock-quotes", partition=0, offset=n)


class LakeTests(TestCase):
    def test_stable_location(self):
        self.assertEqual(object_name(quote()), "quotes/v1/date=2025-01-02/partition=0/00000000000000000000.json")

    def test_readback_mismatch(self):
        client = Mock()
        missing = S3Error(None, "NoSuchKey", "not found", "", "", "")
        with patch("pipeline.storage.read_object", side_effect=[missing, b"wrong"]):
            with self.assertRaises(IOError):
                save(client, quote())
        client.put_object.assert_called_once()

    def test_replay_and_conflict(self):
        client = Mock()
        body = json.dumps(quote(), sort_keys=True, separators=(",",":")).encode()
        with patch("pipeline.storage.read_object", return_value=body):
            self.assertEqual(save(client, quote()), "verified")
            with self.assertRaises(ValueError):
                save(client, quote(price=223))
        client.put_object.assert_not_called()

    def test_failure_prevents_commit(self):
        group = Mock()
        msg = Mock()
        with patch("sink.decode_quote", return_value=quote()), patch("sink.save", side_effect=IOError):
            with self.assertRaises(IOError):
                persist(Mock(), group, msg)
        group.commit.assert_not_called()

    def test_bad_data(self):
        for row in (quote(price=-1), quote(price=float("nan")), quote(n=-1)):
            with self.assertRaises(ValueError):
                validate(row)


class ModelTests(TestCase):
    def setUp(self):
        self.conn = duckdb.connect(":memory:", config={"threads":1})
        self.addCleanup(self.conn.close)

    def test_repeated_batch_and_changed_payload(self):
        self.assertEqual(load(self.conn, [quote()]), 1)
        self.assertEqual(load(self.conn, [quote()]), 1)
        with self.assertRaises(ValueError):
            load(self.conn, [quote(price=900)])

    def test_empty_or_conflicting_batch(self):
        with self.assertRaises(ValueError):
            load(self.conn, [])
        with self.assertRaises(ValueError):
            load(self.conn, [quote(), quote()])

    def test_repeat_source_instant_and_analytical_values(self):
        data = [quote(), quote(1,112,10), quote(2,110,10), quote(3,90,11)]
        load(self.conn, data)
        env = Environment(undefined=StrictUndefined)
        for name in ("bronze_quotes","silver_quotes","gold_daily","gold_latest"):
            sql = (PROJECT / "models" / name.split("_")[0] / (name+".sql")).read_text()
            query = env.from_string(sql).render(target={"type":"duckdb"}, ref=lambda x:x,
                                                source=lambda _, table: "raw." + table)
            self.conn.execute("create view " + name + " as " + query)
        daily = self.conn.execute("select samples, first_price, high_price, low_price, last_price from gold_daily").fetchone()
        self.assertEqual(daily, (3,100,110,90,90))
        current = self.conn.execute("select price,previous_price,change_pct from gold_latest").fetchone()
        self.assertEqual(current[:2], (90,110))
        self.assertAlmostEqual(float(current[2]), -18.1818, places=4)
