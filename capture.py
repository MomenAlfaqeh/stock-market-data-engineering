"""Initialize the lab topic, optionally ingest live symbols or synthetic examples."""
import argparse
import json
import os
from time import monotonic, sleep
from confluent_kafka import Consumer, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from consumer import CONFIG as READ_CONFIG
from producer import CONFIG, TOPIC, Producer, check_topic, publish
from fetch_quote import read_api_key, fetch_quote
from quote import normalize_quote
from pipeline.storage import ROOT


def capture_key():
    if os.name == "nt" and not os.getenv("FINNHUB_API_KEY", "").strip():
        from stock_key import get_key
        saved = get_key()
        if saved:
            return saved
    return read_api_key()


def ensure():
    admin = AdminClient({"bootstrap.servers": CONFIG["bootstrap.servers"]})
    end = monotonic() + 50
    while monotonic() < end:
        try:
            meta = admin.list_topics(timeout=4)
        except KafkaException:
            sleep(2)
            continue
        if TOPIC not in meta.topics:
            future = admin.create_topics([NewTopic(TOPIC, num_partitions=1, replication_factor=1)],
                                         request_timeout=15)[TOPIC]
            future.result(timeout=18)
        else:
            parts = meta.topics[TOPIC].partitions
            if set(parts) != {0}:
                raise RuntimeError("This lab expects exactly one partition")
            if parts[0].leader >= 0:
                return
        sleep(1)
    raise TimeoutError("Kafka not ready")


def main():
    cli = argparse.ArgumentParser()
    options = cli.add_mutually_exclusive_group()
    options.add_argument("--symbols", help="Comma-separated US symbols, one request each")
    options.add_argument("--sample", action="store_true", help="Only for a new, empty lab")
    args = cli.parse_args()
    ensure()
    if not args.sample and not args.symbols:
        return
    producer = Producer(CONFIG)
    check_topic(producer)
    if args.sample:
        reader = Consumer({**READ_CONFIG, "group.id":"sample-check"})
        try:
            _, high = reader.get_watermark_offsets(TopicPartition(TOPIC, 0), timeout=6)
        finally:
            reader.close()
        if high:
            raise SystemExit("Sample loading is allowed only on a new topic. Existing data left intact.")
        data = json.loads((ROOT / "examples" / "captured.json").read_text(encoding="utf8"))
        for event in data:
            print(event["symbol"], publish(producer, event))
        return
    symbols = list(dict.fromkeys(s.strip().upper() for s in args.symbols.split(",") if s.strip()))
    if not symbols:
        raise SystemExit("Specify symbols")
    token = capture_key()
    for number, symbol in enumerate(symbols):
        if number:
            sleep(1)
        event = normalize_quote(symbol, fetch_quote(symbol, token))
        print(symbol, event["quote_time_utc"], publish(producer, event))


if __name__ == "__main__":
    main()
