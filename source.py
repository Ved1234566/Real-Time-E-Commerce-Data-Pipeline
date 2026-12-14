
"""
Fake e-commerce order generator -> Kafka topic `orders`.

Normal run:
    python3 /opt/jobs/producer.py --rate 2

One late event (10 minutes old):
    python3 /opt/jobs/producer.py --late-event 600

Custom bad records:
    python3 /opt/jobs/producer.py --rate 2 --bad-ratio 0.2
"""

import argparse
import json
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer


# Product catalog
CATALOG = {
    "electronics": [
        ("laptop", 900.0),
        ("phone", 600.0),
        ("headphones", 80.0)
    ],
    "grocery": [
        ("rice", 12.0),
        ("milk", 3.0),
        ("coffee", 9.0)
    ],
    "fashion": [
        ("jeans", 45.0),
        ("jacket", 120.0),
        ("sneakers", 70.0)
    ],
    "books": [
        ("novel", 15.0),
        ("textbook", 60.0)
    ],
}

# Kafka internal listeners (inside Docker)
BOOTSTRAP = [
    "kafka1:19092",
    "kafka2:19092",
    "kafka3:19092"
]

TOPIC = "orders"

COUNTRIES = ["IN", "US", "DE", "UK", "SG"]

USERS = [f"user_{i}" for i in range(1, 21)]


# Generate fake order
def make_order(age_seconds: int = 0) -> dict:

    category = random.choice(list(CATALOG))

    product, price = random.choice(CATALOG[category])

    ts = datetime.now(timezone.utc) - timedelta(
        seconds=age_seconds
    )

    return {
        "order_id": str(uuid.uuid4())[:8],
        "user_id": random.choice(USERS),
        "category": category,
        "product": product,
        "quantity": random.randint(1, 3),
        "unit_price": price,
        "country": random.choice(COUNTRIES),
        "event_time": ts.strftime("%Y-%m-%d %H:%M:%S")
    }


# Generate deliberately corrupted records
def corrupt(order: dict):

    kind = random.choice([
        "negative_price",
        "null_user",
        "garbage"
    ])

    if kind == "negative_price":

        order["unit_price"] = -abs(order["unit_price"])

    elif kind == "null_user":

        order["user_id"] = None

    else:

        return None, "not-json-%d" % random.randint(0, 999)

    return order, None


# Main function
def main():

    p = argparse.ArgumentParser()

    p.add_argument(
        "--rate",
        type=float,
        default=2.0,
        help="events per second"
    )

    p.add_argument(
        "--bad-ratio",
        type=float,
        default=0.1,
        help="share of bad records"
    )

    p.add_argument(
        "--late-event",
        type=int,
        default=0,
        help="send ONE order whose event_time is N seconds in the past, then exit"
    )

    args = p.parse_args()

    if args.rate <= 0:
        p.error("--rate must be greater than 0")

    if not 0 <= args.bad_ratio <= 1:
        p.error("--bad-ratio must be between 0 and 1")

    # Kafka producer configuration
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,

        key_serializer=lambda k: k.encode() if k else None,

        value_serializer=lambda v: (
            v if isinstance(v, bytes) else v.encode()
        ),

        acks="all"
    )

    # Send message to Kafka
    def send(order: dict, raw: str = None):

        value = raw if raw is not None else json.dumps(order)

        key = (
            order["user_id"]
            if order and order.get("user_id")
            else None
        )

        md = producer.send(
            TOPIC,
            key=key,
            value=value
        ).get(timeout=10)

        print(
            f"partition={md.partition} "
            f"offset={md.offset} "
            f"key={key} "
            f"value={value}"
        )

    # Send one late event and exit
    if args.late_event:

        send(make_order(age_seconds=args.late_event))

        producer.flush()
        producer.close()
        return

    print(
        f"Producing to '{TOPIC}' at {args.rate}/s - Ctrl+C to stop"
    )

    try:

        while True:

            order = make_order()

            raw = None

            if random.random() < args.bad_ratio:

                order, raw = corrupt(order)

            send(order, raw)

            time.sleep(1.0 / args.rate)

    except KeyboardInterrupt:

        print("\nProducer stopped.")

    finally:

        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
