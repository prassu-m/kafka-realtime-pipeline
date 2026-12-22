"""Consume payments.raw, route validated/DLQ events, and emit aggregates.

Delivery semantics are at-least-once: offsets are committed manually only
after output messages are flushed. The processor's event_id idempotency check
makes replay safe within a run; a production deployment should persist seen
event IDs in a database or compacted topic so replay stays safe across
restarts.
"""
from __future__ import annotations

import argparse
import json
import os

from .processor import PaymentStreamProcessor

TOPIC_RAW = "payments.raw"
TOPIC_VALIDATED = "payments.validated"
TOPIC_DLQ = "payments.dlq"
TOPIC_AGGREGATES = "payments.minute_aggregates"


def main() -> None:
    parser = argparse.ArgumentParser(description="Process payment events from Kafka")
    parser.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--group", default="payment-pipeline-v1")
    parser.add_argument("--from-beginning", action="store_true", help="Replay from earliest offset")
    args = parser.parse_args()

    from confluent_kafka import Consumer, Producer

    consumer = Consumer(
        {
            "bootstrap.servers": args.bootstrap,
            "group.id": args.group,
            "auto.offset.reset": "earliest" if args.from_beginning else "latest",
            "enable.auto.commit": False,
        }
    )
    producer = Producer({"bootstrap.servers": args.bootstrap, "enable.idempotence": True, "acks": "all"})
    processor = PaymentStreamProcessor()
    consumer.subscribe([TOPIC_RAW])
    try:
        while True:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                print(f"consumer error: {message.error()}")
                continue
            try:
                raw = json.loads(message.value().decode())
            except (ValueError, UnicodeDecodeError):
                raw = {"raw_value": message.value().decode(errors="replace")}
            result = processor.process(raw)
            if result.route == "validated" and result.event is not None:
                producer.produce(TOPIC_VALIDATED, key=result.event.customer_id, value=json.dumps(result.event.to_dict()).encode())
            elif result.route == "dlq":
                payload = {"reason": result.reason, "event": raw}
                producer.produce(TOPIC_DLQ, key=str(raw.get("event_id", "unknown")), value=json.dumps(payload).encode())
            else:
                print(f"duplicate skipped: {result.event.event_id if result.event else 'unknown'}")
            producer.flush(10)
            consumer.commit(message=message, asynchronous=False)
    except KeyboardInterrupt:
        print("stopping consumer; flushing minute aggregates")
    finally:
        for aggregate in processor.minute_aggregates():
            producer.produce(
                TOPIC_AGGREGATES,
                key=f"{aggregate['window_start']}|{aggregate['merchant_id']}",
                value=json.dumps(aggregate).encode(),
            )
        producer.flush(10)
        print(json.dumps(processor.summary(), indent=2))
        consumer.close()


if __name__ == "__main__":
    main()
