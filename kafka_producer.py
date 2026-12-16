"""Send acknowledged synthetic events for an existing warehouse user."""

import argparse
import hashlib
import logging
import os
import random
import time
from datetime import UTC, datetime
from uuid import UUID, uuid4

from dotenv import load_dotenv
from kafka import KafkaProducer

from warehouse.events import Event, broker_config


def make_event(user_id):
    return Event(
        schema_version=1,
        event_id=uuid4(),
        user_id=user_id,
        session_id=str(uuid4()),
        event_name=random.choice(["page_view", "click", "purchase", "feature_use"]),
        properties={"source": "demo"},
        occurred_at=datetime.now(UTC),
    )


def run(user_id, count, delay):
    producer = KafkaProducer(**broker_config(), acks="all", retries=3)
    topic = os.getenv("KAFKA_TOPIC", "analytics.events")
    try:
        sent = 0
        while count is None or sent < count:
            event = make_event(user_id)
            producer.send(topic, value=event.model_dump_json().encode(), key=user_id.bytes).get(
                timeout=15
            )
            sent += 1
            logging.getLogger("warehouse.producer").info("acknowledged=%d", sent)
            if count is None or sent < count:
                time.sleep(delay)
    finally:
        producer.close(timeout=10)


def main():
    load_dotenv()
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--user-id",
        type=UUID,
        default=UUID(hashlib.md5(b"warehouse-demo-user-0", usedforsecurity=False).hexdigest()),
    )
    parser.add_argument("--count", type=int)
    parser.add_argument("--delay", type=float, default=0.2)
    args = parser.parse_args()
    if args.delay < 0 or (args.count is not None and args.count < 0):
        parser.error("count and delay must be nonnegative")
    run(args.user_id, args.count, args.delay)


if __name__ == "__main__":
    main()
