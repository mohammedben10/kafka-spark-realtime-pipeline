"""Publish synthetic e-commerce orders to a Kafka topic.

Usage:
    python producer.py --count 20 --interval 0.2
    python producer.py --count 0          # run continuously (Ctrl+C to stop)
"""

import argparse
import json
import random
import signal
import sys
import time
from datetime import datetime, timezone

from confluent_kafka import Producer

import config


def build_order(order_id: int) -> dict:
    name, category, price = random.choice(config.PRODUCTS)
    return {
        "order_id": order_id,
        "product": name,
        "category": category,
        "region": random.choice(config.REGIONS),
        "quantity": random.randint(1, 3),
        "unit_price": price,
        "amount": round(price * random.randint(1, 3), 2),
        "ts": datetime.now(timezone.utc).isoformat(),
    }


def delivery_report(err, msg):
    if err is not None:
        print(f"[producer] delivery failed: {err}", file=sys.stderr)
    else:
        print(f"[producer] delivered -> {msg.topic()}[{msg.partition()}] @ {msg.offset()}")


def main() -> int:
    parser = argparse.ArgumentParser(description="Produce e-commerce order events to Kafka")
    parser.add_argument("--count", type=int, default=20, help="number of events (0 = infinite)")
    parser.add_argument("--interval", type=float, default=config.PRODUCE_INTERVAL_SECONDS)
    parser.add_argument("--bootstrap", default=config.BOOTSTRAP_SERVERS)
    parser.add_argument("--topic", default=config.ORDERS_TOPIC)
    args = parser.parse_args()

    producer = Producer({"bootstrap.servers": args.bootstrap, "client.id": "orders-producer"})

    stopping = {"flag": False}

    def _stop(*_):
        stopping["flag"] = True

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    print(f"[producer] {args.bootstrap} -> topic '{args.topic}' (count={args.count or '∞'})")
    sent = 0
    order_id = 1
    while not stopping["flag"] and (args.count == 0 or sent < args.count):
        order = build_order(order_id)
        producer.produce(
            args.topic,
            key=str(order["order_id"]),
            value=json.dumps(order).encode("utf-8"),
            callback=delivery_report,
        )
        producer.poll(0)
        sent += 1
        order_id += 1
        time.sleep(args.interval)

    producer.flush(timeout=10)
    print(f"[producer] flushed {sent} events")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
