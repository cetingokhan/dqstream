#!/usr/bin/env python3
"""
DQStream — Kafka test publisher
================================
Produces JSON messages to test local Kafka pipelines.

Default topics produced:
  - orders     (matches the "orders-quality" pipeline)
  - events     (matches the "events-validation" pipeline — disabled by default,
                 enable with --topic events)

Requirement:
    pip install kafka-python
"""

import argparse
import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

# ---------------------------------------------------------------------------
# Argument parsing
# ---------------------------------------------------------------------------

def parse_args():
    default_brokers = os.getenv("KAFKA_BROKERS", "localhost:9092")

    p = argparse.ArgumentParser(description="DQStream Kafka test publisher")
    p.add_argument("--brokers", default=default_brokers,
                   help=f"Kafka broker list (default: {default_brokers})")
    p.add_argument("--topic", default="orders",
                   choices=["orders", "events"],
                   help="Target topic (default: orders)")
    p.add_argument("--rate", type=float, default=2.0,
                   help="Messages per second (default: 2.0)")
    p.add_argument("--count", type=int, default=0,
                   help="Stop after N messages; 0 = run forever (default: 0)")
    p.add_argument("--null-ratio", type=float, default=0.05,
                   help="Fraction of messages with null payload fields (default: 0.05)")
    return p.parse_args()


# ---------------------------------------------------------------------------
# Message generators
# ---------------------------------------------------------------------------

CUSTOMER_SEGMENTS = ["premium", "standard", "basic", "trial", "enterprise"]
EVENT_TYPES       = ["page_view", "click", "purchase", "signup", "logout", "error"]


def make_order_message(null_ratio: float) -> dict:
    """
        Build a sample payload for the orders topic.
    """
    amount = None if random.random() < null_ratio else round(random.uniform(1.0, 5000.0), 2)
    price  = None if random.random() < null_ratio else round(random.uniform(0.5, 500.0), 2)

    return {
        "id": str(uuid.uuid4()),
        "ts": datetime.now(timezone.utc).isoformat(),
        "payload": {
            "amount":           amount,
            "price":            price,
            "currency":         random.choice(["USD", "EUR", "GBP", "TRY"]),
            "customer_id":      f"cust_{random.randint(1000, 9999)}",
            "customer_segment": random.choice(CUSTOMER_SEGMENTS),
            "items":            random.randint(1, 20),
        },
    }


def make_event_message(null_ratio: float) -> str:
    """
        Build a sample raw payload for the events topic.

        Payload contains JSON plus an optional `event_type=...` suffix for
        regex-based extraction tests.
    """
    # Occasionally inject a far-future timestamp to trigger the outlier check.
    if random.random() < 0.02:
        ts_epoch = int(time.time()) + random.randint(86400 * 365, 86400 * 365 * 10)
    else:
        ts_epoch = int(time.time()) + random.randint(-300, 300)

    event_type = None if random.random() < null_ratio else random.choice(EVENT_TYPES)

    payload = {
        "event": {
            "id":        str(uuid.uuid4()),
            "timestamp": ts_epoch,
            "user_id":   f"user_{random.randint(10000, 99999)}",
            "session":   str(uuid.uuid4())[:8],
        },
        "meta": {
            "source":   "web",
            "version":  "1.0",
        },
    }

    # Append the regex-matchable key=value pair to the JSON string so that the
    # regex extract rule `event_type=([A-Za-z0-9_]+)` can match it.
    suffix = f" event_type={event_type}" if event_type else ""
    return json.dumps(payload) + suffix


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    args = parse_args()

    try:
        from kafka import KafkaProducer
        from kafka.errors import NoBrokersAvailable
    except ImportError:
        print("ERROR: kafka-python is not installed.")
        print("       Run:  pip install kafka-python")
        raise SystemExit(1)

    print(f"Connecting to Kafka at {args.brokers} ...")
    try:
        producer = KafkaProducer(
            bootstrap_servers=args.brokers,
            value_serializer=lambda v: (v if isinstance(v, bytes) else v.encode("utf-8")),
            key_serializer=lambda k: k.encode("utf-8") if k else None,
            acks="all",
            retries=5,
            retry_backoff_ms=500,
        )
    except NoBrokersAvailable:
        print(f"ERROR: Cannot reach Kafka at {args.brokers}")
        print("       Make sure the cluster is running:  docker compose up -d")
        raise SystemExit(1)

    print(f"Publishing to topic '{args.topic}' at {args.rate} msg/s "
          f"({'∞' if args.count == 0 else args.count} messages)")
    print("Press Ctrl+C to stop.\n")

    interval   = 1.0 / args.rate
    sent       = 0
    null_ratio = args.null_ratio

    try:
        while args.count == 0 or sent < args.count:
            # Build payload
            if args.topic == "orders":
                msg_dict = make_order_message(null_ratio)
                key      = msg_dict["id"]
                value    = json.dumps(msg_dict)
            else:
                key   = str(uuid.uuid4())
                value = make_event_message(null_ratio)

            producer.send(args.topic, key=key, value=value)
            sent += 1

            print(f"[{sent:>6}] → {args.topic}  {value[:120]}{'…' if len(value) > 120 else ''}")

            time.sleep(interval)

    except KeyboardInterrupt:
        print(f"\nInterrupted. Sent {sent} messages.")
    finally:
        producer.flush()
        producer.close()
        print("Producer closed.")


if __name__ == "__main__":
    main()
