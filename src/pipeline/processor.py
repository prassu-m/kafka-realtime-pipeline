"""Stateful stream processor: validation, idempotency, DLQ, and windows.

The same processor is used by the Kafka consumer and by the local validation
run, so the rules exercised locally are the rules used against a broker.
"""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from decimal import Decimal

from .rules import PaymentEvent, parse_event


@dataclass
class Aggregate:
    window_start: datetime
    merchant_id: str
    payment_count: int = 0
    gross_amount: Decimal = Decimal("0")

    def to_dict(self) -> dict:
        return {
            "window_start": self.window_start.isoformat().replace("+00:00", "Z"),
            "merchant_id": self.merchant_id,
            "payment_count": self.payment_count,
            "gross_amount": str(self.gross_amount),
        }


@dataclass
class ProcessResult:
    route: str  # validated | dlq | duplicate
    reason: str | None = None
    event: PaymentEvent | None = None
    raw: dict | None = None


@dataclass
class PaymentStreamProcessor:
    allowed_lateness: timedelta = timedelta(minutes=2)
    seen_event_ids: set[str] = field(default_factory=set)
    max_event_time: datetime | None = None
    aggregates: dict[tuple[datetime, str], Aggregate] = field(default_factory=dict)
    counts: dict[str, int] = field(default_factory=lambda: defaultdict(int))
    dlq_reasons: dict[str, int] = field(default_factory=lambda: defaultdict(int))

    @property
    def watermark(self) -> datetime | None:
        if self.max_event_time is None:
            return None
        return self.max_event_time - self.allowed_lateness

    def process(self, raw: dict) -> ProcessResult:
        self.counts["received"] += 1
        event, reason = parse_event(raw)
        if event is None:
            self.counts["dlq"] += 1
            self.dlq_reasons[reason] += 1
            return ProcessResult(route="dlq", reason=reason, raw=raw)

        if event.event_id in self.seen_event_ids:
            self.counts["duplicates"] += 1
            return ProcessResult(route="duplicate", reason="duplicate_event_id", event=event, raw=raw)

        watermark = self.watermark
        if watermark is not None and event.event_time < watermark:
            self.counts["dlq"] += 1
            self.counts["late"] += 1
            self.dlq_reasons["late_event"] += 1
            return ProcessResult(route="dlq", reason="late_event", event=event, raw=raw)

        self.seen_event_ids.add(event.event_id)
        if self.max_event_time is None or event.event_time > self.max_event_time:
            self.max_event_time = event.event_time
        key = (event.window_start, event.merchant_id)
        aggregate = self.aggregates.setdefault(key, Aggregate(event.window_start, event.merchant_id))
        aggregate.payment_count += 1
        aggregate.gross_amount += event.amount
        self.counts["validated"] += 1
        return ProcessResult(route="validated", event=event, raw=raw)

    def minute_aggregates(self) -> list[dict]:
        return [self.aggregates[key].to_dict() for key in sorted(self.aggregates)]

    def window_totals(self) -> list[dict]:
        totals: dict[datetime, Aggregate] = {}
        for aggregate in self.aggregates.values():
            total = totals.setdefault(aggregate.window_start, Aggregate(aggregate.window_start, "all"))
            total.payment_count += aggregate.payment_count
            total.gross_amount += aggregate.gross_amount
        return [
            {
                "window_start": total.window_start.isoformat().replace("+00:00", "Z"),
                "payment_count": total.payment_count,
                "gross_amount": str(total.gross_amount),
            }
            for _, total in sorted(totals.items())
        ]

    def summary(self) -> dict:
        revenue = sum((a.gross_amount for a in self.aggregates.values()), Decimal("0"))
        return {
            "received": self.counts["received"],
            "validated": self.counts["validated"],
            "duplicates": self.counts["duplicates"],
            "dlq": self.counts["dlq"],
            "late": self.counts["late"],
            "aggregate_rows": len(self.aggregates),
            "windows": len(self.window_totals()),
            "gross_revenue": str(revenue),
            "dlq_reasons": dict(sorted(self.dlq_reasons.items())),
        }
