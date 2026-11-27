import argparse
import json
import logging
import signal

from confluent_kafka import Consumer, KafkaException

from apppulse.config import TOPIC, kafka_config
from apppulse.database import connect, process_event, store_event
from apppulse.events import validate


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("storage", "analytics"))
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    consumer = Consumer({**kafka_config(), "group.id": f"apppulse-{args.mode}-v1",
                         "auto.offset.reset": "earliest", "enable.auto.commit": False,
                         "enable.auto.offset.store": False})
    handler = store_event if args.mode == "storage" else process_event
    consumer.subscribe([TOPIC])
    count = 0
    try:
        with connect() as conn:
            while running:
                message = consumer.poll(1)
                if message is None:
                    continue
                if message.error():
                    raise KafkaException(message.error())
                event = validate(json.loads(message.value()))
                if message.key() != event["platform"].encode():
                    raise ValueError("Message key must match event platform")
                handler(conn, event)
                # PostgreSQL commits first. If Kafka commit fails, redelivery is
                # safe because event IDs and state changes are transactional.
                consumer.commit(message=message, asynchronous=False)
                count += 1
                if count % 100 == 0:
                    logging.info("%s processed %s messages", args.mode, count)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
