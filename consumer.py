"""Consume order events from Kafka and print a running revenue summary.

Usage:
    python consumer.py                    # consume continuously
    python consumer.py --timeout 15       # stop after 15s of idle time
"""

import argparse
import json
import signal
from collections import defaultdict

from confluent_kafka import Consumer, KafkaError

import config


def main() -> int:
    parser = argparse.ArgumentParser(description="Consume order events from Kafka")
    parser.add_argument("--bootstrap", default=config.BOOTSTRAP_SERVERS)
    parser.add_argument("--topic", default=config.ORDERS_TOPIC)
    parser.add_argument("--group", default=config.CONSUMER_GROUP)
    parser.add_argument("--timeout", type=float, default=0, help="stop after N idle seconds (0 = never)")
    args = parser.parse_args()

    consumer = Consumer(
        {
            "bootstrap.servers": args.bootstrap,
            "group.id": args.group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": True,
        }
    )
    consumer.subscribe([args.topic])

    running = {"flag": False}

    def _stop(*_):
        running["flag"] = True

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    revenue = defaultdict(float)
    counts = defaultdict(int)
    total = 0
    idle_since = None

    print(f"[consumer] listening on '{args.topic}' as '{args.group}' (Ctrl+C to stop)")

    try:
        while not running["flag"]:
            msg = consumer.poll(1.0)
            if msg is None:
                if args.timeout:
                    idle_since = idle_since or __import__("time").monotonic()
                    if __import__("time").monotonic() - idle_since >= args.timeout:
                        print("[consumer] idle timeout reached")
                        break
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print(f"[consumer] error: {msg.error()}")
                continue

            idle_since = None
            order = json.loads(msg.value().decode("utf-8"))
            revenue[order["category"]] += order["amount"]
            counts[order["category"]] += 1
            total += 1
            print(
                f"[consumer] #{total:<4} {order['product']:<24} "
                f"{order['region']:<11} ${order['amount']:>8.2f}"
            )
    finally:
        consumer.close()

    print("\n=== revenue by category ===")
    for category in sorted(revenue, key=revenue.get, reverse=True):
        print(f"{category:<14} ${revenue[category]:>10.2f}  ({counts[category]} orders)")
    print(f"{'TOTAL':<14} ${sum(revenue.values()):>10.2f}  ({total} orders)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
