"""الدرس 3.6 — قراءة عدد محدود من الرسائل وتثبيت التقدم بعد نجاح المعالجة."""

import argparse
import os
from datetime import datetime, timedelta
import json
from math import isfinite
import sys
from time import monotonic

from confluent_kafka import Consumer, KafkaException, TopicPartition


TOPIC = "stock-quotes"
GROUP = "lesson36-reader"
CONFIG = {
    "bootstrap.servers": os.getenv("LAB_KAFKA_BROKER", "127.0.0.1:9092"),
    "client.id": "stock-lab-consumer",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
    "enable.auto.offset.store": False,
    "allow.auto.create.topics": False,
    "queued.max.messages.kbytes": 512,
    "fetch.max.bytes": 1048576,
}


def decode_quote(message):
    """عكس عملية الترميز في producer.py مع فحص المفتاح والحقول."""
    if not message.key() or not message.value():
        raise ValueError("Empty key or value")
    key = message.key().decode("utf-8")
    event = json.loads(message.value().decode("utf-8"))
    if not isinstance(event, dict) or not key.strip() or event.get("symbol") != key:
        raise ValueError("Invalid quote or symbol/key mismatch")
    price = event.get("price")
    if type(price) not in (float, int) or not isfinite(price) or price <= 0:
        raise ValueError("Expected a positive price")
    stamp = event.get("quote_time_utc")
    if not isinstance(stamp, str) or datetime.fromisoformat(stamp).utcoffset() != timedelta(0):
        raise ValueError("Expected a UTC timestamp")
    return event


def process_quote(event):
    # في هذا الدرس تكتمل المعالجة بعرض الرسالة. سنضيف التخزين في مرحلة لاحقة.
    print(json.dumps(event, ensure_ascii=False, allow_nan=False), flush=True)


def commit_one(consumer, message):
    results = consumer.commit(message=message, asynchronous=False)
    if not results or len(results) != 1:
        raise RuntimeError("No unique commit confirmation. Check --status.")
    saved = results[0]
    if saved.error is not None:
        raise KafkaException(saved.error)
    if (saved.topic, saved.partition, saved.offset) != (
        message.topic(), message.partition(), message.offset() + 1
    ):
        raise RuntimeError("Unexpected commit response. Check --status.")
    return saved.offset


def consume(consumer, limit, preview, idle_seconds):
    consumer.subscribe([TOPIC])
    count = 0
    deadline = monotonic() + idle_seconds
    while count < limit:
        remaining = deadline - monotonic()
        if remaining <= 0:
            print(f"Idle timeout. Processed {count}/{limit}.")
            return
        message = consumer.poll(timeout=min(1.0, remaining))
        if message is None:
            continue
        if message.error() is not None:
            raise KafkaException(message.error())

        print(f"Read {message.topic()} partition={message.partition()} offset={message.offset()}")
        event = decode_quote(message)
        process_quote(event)
        if preview:
            print("Preview only. No commit.")
        else:
            next_offset = commit_one(consumer, message)
            print(f"Committed next_offset={next_offset}", flush=True)
        count += 1
        deadline = monotonic() + idle_seconds


def show_status(consumer):
    """فحص مواضع المجموعة دون الانضمام إلى عملية توزيع الأقسام أو تعديل التقدم."""
    topic = consumer.list_topics(timeout=6).topics.get(TOPIC)
    if not topic or topic.error or not topic.partitions:
        raise RuntimeError(f"Topic {TOPIC} is unavailable")
    for number in sorted(topic.partitions):
        part = TopicPartition(TOPIC, number)
        low, high = consumer.get_watermark_offsets(part, timeout=6)
        saved = consumer.committed([part], timeout=6)[0]
        if saved.error is not None:
            raise KafkaException(saved.error)
        current = saved.offset if saved.offset >= 0 else "unset"
        lag = high - saved.offset if low <= saved.offset <= high else "n/a"
        print(f"partition={number} start={low} end={high} committed={current} lag={lag}")


def main():
    parser = argparse.ArgumentParser(description="Read stock quotes from local Kafka.")
    parser.add_argument("--group", default=GROUP)
    parser.add_argument("--limit", type=int, default=1, help="Maximum records per run")
    parser.add_argument("--idle-seconds", type=int, default=12)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--preview", action="store_true", help="Process without committing")
    mode.add_argument("--status", action="store_true", help="Inspect offsets only")
    args = parser.parse_args()
    if args.limit < 1 or args.idle_seconds < 1 or not args.group.strip():
        parser.error("Use a non-empty group and positive limits")

    print(f"Group={args.group} topic={TOPIC}", flush=True)
    try:
        consumer = Consumer({**CONFIG, "group.id": args.group})
        try:
            if args.status:
                show_status(consumer)
            else:
                consume(consumer, args.limit, args.preview, args.idle_seconds)
        finally:
            consumer.close()
    except KeyboardInterrupt:
        print("Stopped. Check --status before resuming.", file=sys.stderr)
        return 130
    except (KafkaException, ValueError, RuntimeError, OSError, OverflowError) as error:
        print(f"Error: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
