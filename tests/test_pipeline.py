import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from pipeline.processor import PaymentStreamProcessor
from pipeline.rules import parse_event


def load_events():
    return [json.loads(line) for line in (ROOT / "data/sample_events.jsonl").read_text().splitlines() if line.strip()]


def test_parse_valid_event():
    event, reason = parse_event(load_events()[0])
    assert reason is None
    assert event.event_id == "pay-1001"
    assert str(event.amount) == "120.50"


def test_negative_amount_goes_to_dlq():
    processor = PaymentStreamProcessor()
    result = processor.process({"event_id": "x", "customer_id": "c", "merchant_id": "m", "amount": "-1", "currency": "USD", "event_time": "2026-12-22T10:00:00Z", "status": "completed"})
    assert result.route == "dlq"
    assert result.reason == "negative_or_zero_amount"


def test_missing_field_goes_to_dlq():
    processor = PaymentStreamProcessor()
    result = processor.process({"event_id": "x", "merchant_id": "m", "amount": "10", "currency": "USD", "event_time": "2026-12-22T10:00:00Z", "status": "completed"})
    assert result.route == "dlq"
    assert result.reason == "missing_field:customer_id"


def test_duplicate_event_is_idempotent():
    processor = PaymentStreamProcessor()
    event = load_events()[0]
    assert processor.process(event).route == "validated"
    assert processor.process(event).route == "duplicate"
    assert processor.summary()["validated"] == 1


def test_late_event_goes_to_dlq():
    processor = PaymentStreamProcessor()
    for event in load_events():
        processor.process(event)
    assert processor.summary()["late"] == 1
    assert processor.dlq_reasons["late_event"] == 1


def test_sample_stream_summary_and_windows():
    processor = PaymentStreamProcessor()
    for event in load_events():
        processor.process(event)
    summary = processor.summary()
    assert summary["received"] == 11
    assert summary["validated"] == 7
    assert summary["duplicates"] == 1
    assert summary["dlq"] == 3
    assert summary["windows"] == 4
    assert summary["gross_revenue"] == "624.98"
    assert [row["gross_amount"] for row in processor.window_totals()] == ["195.50", "249.49", "119.99", "60.00"]
