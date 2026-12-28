"""Scheduled capture. The credential exists only in container RAM."""
import os
from pathlib import Path
from time import sleep, time

from capture import ensure
from fetch_quote import fetch_quote
from producer import CONFIG, Producer, check_topic, publish
from quote import normalize_quote

SYMBOLS = ("AAPL", "MSFT", "TSLA", "NVDA")


def collect(token, deadline):
    records = []
    for symbol in SYMBOLS:
        if records:
            sleep(1)
        if time() >= deadline:
            raise RuntimeError("Market capture window expired")
        records.append(normalize_quote(symbol, fetch_quote(symbol, token)))
    return records


def main():
    path = Path("/dev/shm/stock-key")
    token = path.read_text(encoding="ascii").strip()
    path.unlink()
    if not token:
        raise ValueError("Missing Finnhub credential")
    ensure()
    producer = Producer(CONFIG)
    check_topic(producer)
    if os.environ["LAB_MODE"] == "check":
        if token != "pipe-check":
            raise RuntimeError("Input pipe check failed")
        print("Credential pipe and Kafka ready. No API requests or writes.")
        return
    if os.environ["LAB_MODE"] != "hourly":
        raise RuntimeError("Expected an hourly trigger")
    # Validate all four responses before publishing any of them.
    records = collect(token, int(os.environ["LAB_UNTIL"]))
    for event in records:
        print(event["symbol"], event["quote_time_utc"], publish(producer, event))


if __name__ == "__main__":
    main()
