"""الدرس 3.5 — طلب واحد من Finnhub ورسالة واحدة إلى Kafka."""

import argparse
import os
import json
import sys

from confluent_kafka import KafkaException, Producer

from fetch_quote import fetch_quote, read_api_key
from quote import normalize_quote


TOPIC = "stock-quotes"
CONFIG = {
    "bootstrap.servers": os.getenv("LAB_KAFKA_BROKER", "127.0.0.1:9092"),
    "client.id": "stock-lab-producer",
    "allow.auto.create.topics": False,
    "acks": "all",
    "enable.idempotence": True,
    "message.timeout.ms": 12000,
    "queue.buffering.max.kbytes": 1024,
}


def check_topic(producer):
    """نتأكد من وجود الموضوع وقائد القسم قبل استهلاك طلب من Finnhub."""
    metadata = producer.list_topics(timeout=6)
    topic = metadata.topics.get(TOPIC)
    if topic is None or topic.error or not topic.partitions:
        raise RuntimeError(f"Topic {TOPIC} unavailable. Check lesson 3.4.")
    if any(p.error or p.leader < 0 for p in topic.partitions.values()):
        raise RuntimeError("Kafka partition has no ready leader.")


def publish(producer, event):
    """ننتظر تقرير التسليم حتى نعرف موضع الرسالة الفعلي."""
    key = event["symbol"].encode("utf-8")
    value = json.dumps(event, separators=(",", ":"), allow_nan=False).encode("utf-8")
    reports = []

    def on_delivery(error, message):
        reports.append((error, message))

    producer.produce(TOPIC, key=key, value=value, on_delivery=on_delivery)
    pending = producer.flush(15)
    if pending or not reports:
        raise RuntimeError("Delivery unconfirmed. Check the Kafka log before retrying.")
    error, message = reports[0]
    if error is not None:
        raise RuntimeError(f"Kafka delivery failed: {error}. Check offsets before retrying.")
    return message.partition(), message.offset()


def main():
    parser = argparse.ArgumentParser(description="Publish one Finnhub quote to Kafka.")
    parser.add_argument("symbol", nargs="?", default="MSFT")
    parser.add_argument("--check", action="store_true", help="Check Kafka only, no API request or write.")
    args = parser.parse_args()
    symbol = args.symbol.strip().upper()
    if not symbol:
        parser.error("Missing symbol")

    try:
        producer = Producer(CONFIG)
        check_topic(producer)
        print(f"Kafka ready: {TOPIC}", flush=True)
        if args.check:
            return 0
        raw = fetch_quote(symbol, read_api_key())
        event = normalize_quote(symbol, raw)
        print("Finnhub:", json.dumps(event), flush=True)
        partition, offset = publish(producer, event)
        print(f"Delivered: topic={TOPIC} partition={partition} offset={offset} key={symbol}")
        return 0
    except (KafkaException, BufferError, ValueError, RuntimeError) as error:
        print(f"Error: {error}", file=sys.stderr)
        return 1
    except (KeyboardInterrupt, EOFError):
        print("Cancelled. Check offsets before retrying.", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
