"""
Ingestion service: consumes the Wikimedia EventStreams SSE firehose and
produces raw edit events to Kafka.

This is deliberately thin — its ONLY job is reliable transport.
All filtering/enrichment happens downstream in the processor,
so we never lose raw data to a bug in business logic.
"""

import json
import logging
import os
import time

import requests
from confluent_kafka import Producer
from sseclient import SSEClient

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("ingest")

STREAM_URL = "https://stream.wikimedia.org/v2/stream/recentchange"
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC_RAW", "wiki.raw-edits")

# Wikimedia's robot policy (https://w.wiki/4wJS) rejects requests without an
# identifying User-Agent — the default "python-requests/x.x" gets a 403.
CONTACT = os.getenv("WIKIMEDIA_CONTACT", "wikiwars-dev@example.com")
REQUEST_HEADERS = {
    "Accept": "text/event-stream",
    "User-Agent": f"WikiWars/0.1 (conflict-detection research; contact: {CONTACT})",
}

# Keep only real page edits (the stream also carries log events, categorization, etc.)
KEEP_TYPES = {"edit", "new"}

# Nudge the producer to send partial batches even during a lull, so events
# don't sit buffered indefinitely waiting for linger.ms to fill up.
FLUSH_INTERVAL_SECONDS = 5


def should_keep(change: dict) -> bool:
    return change.get("type") in KEEP_TYPES


def make_key(change: dict) -> str:
    # Key by "wiki:title" so all edits to one article land in the same
    # partition -> ordering preserved where it matters.
    return f"{change.get('wiki', '?')}:{change.get('title', '?')}"


def delivery_report(err, msg):
    if err is not None:
        log.error("Delivery failed for %s: %s", msg.key(), err)


def produce_with_retry(producer: Producer, topic: str, key: str, value: bytes) -> None:
    """producer.produce() raises BufferError when the local queue is full.
    Back off and retry instead of silently dropping the event."""
    while True:
        try:
            producer.produce(topic, key=key.encode(), value=value, callback=delivery_report)
            return
        except BufferError:
            log.warning("Producer queue full; backing off")
            producer.poll(0.5)


def run(producer: Producer) -> None:
    log.info("Connecting to %s", STREAM_URL)

    # SSE with auto-reconnect: Wikimedia sends a Last-Event-ID we could persist
    # for exactly-once-ish resume — a nice Phase 5 improvement.
    response = requests.get(STREAM_URL, stream=True, headers=REQUEST_HEADERS)
    response.raise_for_status()  # fail loudly (and hit the backoff below) instead of
    # silently iterating zero events off an error page
    client = SSEClient(response)

    count = 0
    last_flush = time.time()
    for event in client.events():
        if event.event != "message" or not event.data:
            continue
        try:
            change = json.loads(event.data)
        except json.JSONDecodeError:
            continue

        if not should_keep(change):
            continue

        key = make_key(change)
        produce_with_retry(producer, TOPIC, key, event.data.encode())

        count += 1
        if count % 500 == 0:
            log.info("Produced %d events (last: %s)", count, key)

        producer.poll(0)
        if time.time() - last_flush > FLUSH_INTERVAL_SECONDS:
            producer.flush(0)
            last_flush = time.time()


if __name__ == "__main__":
    producer = Producer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            "linger.ms": 50,           # small batching window
            "compression.type": "lz4",
        }
    )
    try:
        while True:
            try:
                run(producer)
            except Exception:  # noqa: BLE001 — top-level retry loop
                log.exception("Stream died; reconnecting in 5s")
                time.sleep(5)
    except KeyboardInterrupt:
        log.info("Interrupted; flushing producer before exit")
    finally:
        producer.flush(10)
