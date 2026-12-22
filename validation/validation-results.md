# Kafka Pipeline Validation Results

This validation run exercises the same processor rules used by the Kafka consumer, using synthetic payment events only. It is a local processor validation run and does not claim a live broker run. Docker Compose is provided in the repository to run the producer and consumer against Redpanda, a Kafka-compatible broker.

![Kafka pipeline validation results](results.gif)

## Summary

| Metric | Result |
| --- | ---: |
| Received | 11 |
| Validated | 7 |
| Duplicates skipped | 1 |
| DLQ | 3 |
| Late events | 1 |
| One-minute windows | 4 |
| Merchant-minute aggregate rows | 7 |
| Gross revenue | 624.98 |

## DLQ reasons

| Reason | Count |
| --- | ---: |
| `late_event` | 1 |
| `missing_field:customer_id` | 1 |
| `negative_or_zero_amount` | 1 |

## Window totals

| Window start (UTC) | Payments | Gross amount |
| --- | ---: | ---: |
| 2026-12-22T10:00:00Z | 2 | 195.50 |
| 2026-12-22T10:01:00Z | 2 | 249.49 |
| 2026-12-22T10:02:00Z | 2 | 119.99 |
| 2026-12-22T10:03:00Z | 1 | 60.00 |

## Checks validated

- Valid payment events are routed to `payments.validated`.
- Negative amount event `pay-1004` is routed to `payments.dlq`.
- Missing `customer_id` event `pay-1005` is routed to `payments.dlq`.
- Duplicate `pay-1002` is skipped and does not double-count revenue.
- Late event `pay-1009` is routed to `payments.dlq` with reason `late_event`.
- Aggregates are produced by event-time one-minute windows and merchant.
- Gross revenue across validated events is `624.98`.

Machine-readable output: [`validation-results.json`](validation-results.json).

Run it again with:

```bash
python validation/run_validation.py
```
