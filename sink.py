"""One bounded, single-partition Kafka snapshot to MinIO."""
import argparse
from time import monotonic
from confluent_kafka import Consumer, TopicPartition, KafkaException
from consumer import CONFIG, TOPIC, commit_one, decode_quote
from pipeline.storage import storage, save, BUCKET

GROUP = "minio-quotes-v1"


def persist(client, consumer, msg, replay=False):
    event = decode_quote(msg)
    row = dict(event, topic=msg.topic(), partition=msg.partition(), offset=msg.offset())
    result = save(client, row)
    if not replay:
        commit_one(consumer, msg)
    print(result, event["symbol"], "offset", msg.offset())


def drain(replay=False):
    client = storage()
    if not client.bucket_exists(BUCKET):
        client.make_bucket(BUCKET)
    consumer = Consumer({**CONFIG, "group.id": GROUP})
    try:
        topic = consumer.list_topics(timeout=8).topics.get(TOPIC)
        if not topic or set(topic.partitions) != {0}:
            raise RuntimeError("Expected the single partition created in lesson 3.4")
        tp = TopicPartition(TOPIC, 0)
        start, end = consumer.get_watermark_offsets(tp, timeout=8)
        previous = consumer.committed([tp], timeout=8)[0]
        if previous.error is not None:
            raise KafkaException(previous.error)
        pos = start if replay or previous.offset < 0 else previous.offset
        if not start <= pos <= end:
            raise RuntimeError("Stored offset outside retention. Inspect before continuing.")
        print(f"snapshot [{pos}, {end}) replay={replay}")
        if pos == end:
            return
        if replay:
            consumer.assign([TopicPartition(TOPIC, 0, start)])
        else:
            consumer.subscribe([TOPIC])
        deadline = monotonic() + 25
        while pos < end:
            if monotonic() > deadline:
                raise TimeoutError("Snapshot incomplete. Re-run after checking Kafka.")
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                raise KafkaException(msg.error())
            if msg.offset() >= end:
                break
            persist(client, consumer, msg, replay)
            pos = msg.offset() + 1
            deadline = monotonic() + 25
    finally:
        consumer.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--replay", action="store_true", help="Recheck retained records without committing")
    drain(parser.parse_args().replay)
