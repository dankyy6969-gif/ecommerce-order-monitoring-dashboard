"""Simulates a stream of e-commerce orders and publishes them to Kafka."""
import json
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from config import KAFKA_BOOTSTRAP, TOPIC

CATEGORIES = {  # category -> (min_price, max_price)
    "electronics": (50, 1500),
    "clothing": (15, 200),
    "home": (20, 600),
    "books": (5, 60),
    "toys": (8, 120),
}
REGIONS = ["north", "south", "east", "west"]
LATE_EVENT_PROBABILITY = 0.05   # share of orders delivered late
MAX_LATENESS_SECONDS = 90       # late events stay inside the 2-minute watermark


def ensure_topic() -> None:
    admin = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP)
    try:
        admin.create_topics([NewTopic(name=TOPIC, num_partitions=3, replication_factor=1)])
    except TopicAlreadyExistsError:
        pass
    finally:
        admin.close()


def make_order() -> dict:
    category = random.choice(list(CATEGORIES))
    low, high = CATEGORIES[category]
    event_time = datetime.now(timezone.utc)
    if random.random() < LATE_EVENT_PROBABILITY:
        event_time -= timedelta(seconds=random.randint(10, MAX_LATENESS_SECONDS))
    return {
        "order_id": str(uuid.uuid4()),
        "timestamp": event_time.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        "category": category,
        "amount": round(random.uniform(low, high), 2),
        "region": random.choice(REGIONS),
    }


def main() -> None:
    ensure_topic()
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    print(f"Producing orders to '{TOPIC}' (Ctrl+C to stop)")
    try:
        while True:
            order = make_order()
            producer.send(TOPIC, order)
            print(order)
            time.sleep(random.uniform(0.1, 0.6))
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
