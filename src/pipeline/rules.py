"""Schema and business validation rules for payment events."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation

REQUIRED_FIELDS = ("event_id", "customer_id", "merchant_id", "amount", "currency", "event_time", "status")
ALLOWED_CURRENCIES = {"USD"}
ALLOWED_STATUSES = {"completed"}


@dataclass(frozen=True)
class PaymentEvent:
    event_id: str
    customer_id: str
    merchant_id: str
    amount: Decimal
    currency: str
    event_time: datetime
    status: str

    @property
    def window_start(self) -> datetime:
        return self.event_time.replace(second=0, microsecond=0)

    def to_dict(self) -> dict:
        return {
            "event_id": self.event_id,
            "customer_id": self.customer_id,
            "merchant_id": self.merchant_id,
            "amount": str(self.amount),
            "currency": self.currency,
            "event_time": self.event_time.isoformat().replace("+00:00", "Z"),
            "status": self.status,
        }


def parse_event(raw: dict) -> tuple[PaymentEvent | None, str | None]:
    """Return (event, None) when valid, otherwise (None, dlq_reason)."""
    if not isinstance(raw, dict):
        return None, "invalid_payload"
    for field in REQUIRED_FIELDS:
        if raw.get(field) in (None, ""):
            return None, f"missing_field:{field}"
    try:
        amount = Decimal(str(raw["amount"]))
    except (InvalidOperation, ValueError):
        return None, "invalid_amount"
    if amount <= 0:
        return None, "negative_or_zero_amount"
    if raw["currency"] not in ALLOWED_CURRENCIES:
        return None, "unsupported_currency"
    if raw["status"] not in ALLOWED_STATUSES:
        return None, "unsupported_status"
    try:
        event_time = datetime.fromisoformat(str(raw["event_time"]).replace("Z", "+00:00"))
    except ValueError:
        return None, "invalid_event_time"
    if event_time.tzinfo is None:
        event_time = event_time.replace(tzinfo=timezone.utc)
    return PaymentEvent(
        event_id=str(raw["event_id"]),
        customer_id=str(raw["customer_id"]),
        merchant_id=str(raw["merchant_id"]),
        amount=amount,
        currency=str(raw["currency"]),
        event_time=event_time.astimezone(timezone.utc),
        status=str(raw["status"]),
    ), None
