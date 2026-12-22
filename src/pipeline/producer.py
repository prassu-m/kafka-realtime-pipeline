"""Publish synthetic payment events to payments.raw."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

TOPIC_RAW = "payments.raw"


def delivery_report(error, message) -> None:
    if error is not None:
        print(f"delivery failed: {error}")
    else:
        print(f"delivered key={message.key().decode()} partition={message.partition()} offset={message.offset()}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Publish payment events to Kafka")
    parser.add_argument("--file", default="data/sample_events.jsonl")
    parser.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    args = parser.parse_args()

    from confluent_kafka import Producer

    producer = Producer({"bootstrap.servers": args.bootstrap, "enable.idempotence": True, "acks": "all"})
    for line in Path(args.file).read_text().splitlines():
        if not line.strip():
            continue
        event = json.loads(line)
        producer.produce(
            TOPIC_RAW,
            key=str(event.get("customer_id") or event.get("event_id") or "unknown"),
            value=json.dumps(event).encode(),
            headers={"event_id": str(event.get("event_id", ""))},
            callback=delivery_report,
        )
        producer.poll(0)
    remaining = producer.flush(10)
    if remaining:
        raise SystemExit(f"{remaining} messages were not delivered")


if __name__ == "__main__":
    main()
