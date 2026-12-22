"""Local validation run using the same processor as the Kafka consumer.

This exercises schema validation, DLQ routing, duplicate handling, late-event
handling, and event-time window aggregation with synthetic events. It does not
require Docker or a live broker.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from pipeline.processor import PaymentStreamProcessor  # noqa: E402


def main() -> None:
    events = [json.loads(line) for line in (ROOT / "data/sample_events.jsonl").read_text().splitlines() if line.strip()]
    processor = PaymentStreamProcessor()
    routes = []
    for raw in events:
        result = processor.process(raw)
        routes.append({"event_id": raw.get("event_id"), "route": result.route, "reason": result.reason})
    output = {
        "validation": "local processor validation run with synthetic events",
        "topics": {
            "raw": "payments.raw",
            "validated": "payments.validated",
            "dlq": "payments.dlq",
            "minute_aggregates": "payments.minute_aggregates",
        },
        "summary": processor.summary(),
        "window_totals": processor.window_totals(),
        "minute_aggregates": processor.minute_aggregates(),
        "routes": routes,
    }
    summary = output["summary"]
    assert summary == {
        "received": 11,
        "validated": 7,
        "duplicates": 1,
        "dlq": 3,
        "late": 1,
        "aggregate_rows": 7,
        "windows": 4,
        "gross_revenue": "624.98",
        "dlq_reasons": {
            "late_event": 1,
            "missing_field:customer_id": 1,
            "negative_or_zero_amount": 1,
        },
    }, summary
    out_path = ROOT / "validation/validation-results.json"
    out_path.write_text(json.dumps(output, indent=2) + "\n")
    print("VALIDATION_RESULT_JSON")
    print(json.dumps(output, indent=2))
    print("All Kafka pipeline validation checks passed.")


if __name__ == "__main__":
    main()
