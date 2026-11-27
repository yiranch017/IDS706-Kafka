import logging
import os
import signal
import time
from datetime import datetime, timezone

from confluent_kafka import Producer
from apppulse.config import TOPIC, kafka_config
from apppulse.events import EventSource
import json


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    producer = Producer({**kafka_config(), "enable.idempotence": True,
                         "acks": "all", "client.id": "apppulse-producer"})
    source = EventSource(int(os.getenv("SEED", "42")))
    interval = float(os.getenv("EVENT_INTERVAL", "0.1"))
    if interval <= 0:
        raise ValueError("EVENT_INTERVAL must be positive")
    start = time.monotonic()
    sequence = 0
    failures = []

    def delivered(error, _message):
        if error:
            failures.append(str(error))

    logging.info("Starting run %s", source.run_id)
    while running:
        if failures:
            raise RuntimeError(f"Kafka delivery failed: {failures[0]}")
        event = source.event(sequence, time.monotonic() - start, datetime.now(timezone.utc))
        payload = json.dumps(event).encode()
        while running:
            try:
                producer.produce(TOPIC, key=event["platform"].encode(), value=payload, callback=delivered)
                break
            except BufferError:
                producer.poll(0.5)
        producer.poll(0)
        sequence += 1
        if sequence % 100 == 0:
            logging.info("Queued %s events", sequence)
        time.sleep(interval)
    remaining = producer.flush(30)
    if remaining or failures:
        raise RuntimeError("Producer shut down with undelivered events")


if __name__ == "__main__":
    main()
