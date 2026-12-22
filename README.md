# Kafka Realtime Payment Pipeline

A portfolio data engineering project that processes synthetic payment events with Kafka, schema validation, dead-letter routing, idempotency checks, late-event handling, and event-time window aggregation.

The project uses synthetic data only. It does not contain employer code, employer data, credentials, or production topic names.

## Validation results

The local validation run exercises the same processor rules used by the Kafka consumer. It does not require Docker or a live broker.

![Kafka pipeline validation results](validation/results.gif)

- Received: **11** synthetic payment events
- Validated: **7** events
- Dead-letter topic: **3** events
- Duplicates skipped: **1**
- One-minute windows: **4**
- Merchant-minute aggregate rows: **7**
- Gross revenue aggregated: **624.98**

Detailed output: [validation results](validation/validation-results.md) and [validation-results.json](validation/validation-results.json).

## Architecture

![Kafka realtime payment pipeline architecture](docs/architecture.gif)

A producer publishes payment events to `payments.raw`. The consumer validates each event, checks for duplicate `event_id` values, applies a watermark for late events, routes valid records to `payments.validated`, sends invalid or late records to `payments.dlq`, and emits one-minute merchant aggregates to `payments.minute_aggregates`.

## Topics

| Topic | Purpose |
| --- | --- |
| `payments.raw` | Incoming synthetic payment events |
| `payments.validated` | Events that pass schema and business validation |
| `payments.dlq` | Invalid, missing-field, and late events with a reason |
| `payments.minute_aggregates` | One-minute payment count and gross amount by merchant |

## Streaming correctness

- **Schema validation:** required fields, positive amount, supported currency, supported status, and parseable event time are checked before an event can be validated.
- **Dead-letter handling:** invalid records are not dropped silently. They are routed to `payments.dlq` with a machine-readable reason such as `negative_or_zero_amount`, `missing_field:customer_id`, or `late_event`.
- **Idempotency:** duplicate `event_id` values are skipped so replay does not double-count revenue within a processor run. A production deployment should persist seen event IDs in a database or compacted topic for restart-safe replay.
- **Event-time windows:** aggregates use event time, not processing time. The watermark is max event time minus 2 minutes; events older than the watermark are treated as late.
- **Checkpoint and replay thinking:** the consumer uses manual offset commits after output flush, giving at-least-once delivery. Replay from earliest is supported with `--from-beginning`; idempotency checks protect aggregates from duplicate delivery.

## Sample events

`data/sample_events.jsonl` includes valid payments across four one-minute windows and three merchants, plus:

- duplicate `pay-1002`
- negative amount `pay-1004`
- missing `customer_id` in `pay-1005`
- late event `pay-1009`

## Run local validation

```bash
python validation/run_validation.py
```

Expected summary:

```json
{
  "received": 11,
  "validated": 7,
  "duplicates": 1,
  "dlq": 3,
  "late": 1,
  "aggregate_rows": 7,
  "windows": 4,
  "gross_revenue": "624.98"
}
```

## Run tests

```bash
pip install -r requirements-dev.txt
pytest -q
```

## Run with Docker and a real broker

Docker Compose starts Redpanda, a Kafka-compatible broker, on `localhost:19092`.

```bash
docker compose up -d
pip install -r requirements.txt
export KAFKA_BOOTSTRAP_SERVERS=localhost:19092
PYTHONPATH=src python -m pipeline.consumer --from-beginning
```

In another terminal:

```bash
export KAFKA_BOOTSTRAP_SERVERS=localhost:19092
PYTHONPATH=src python -m pipeline.producer --file data/sample_events.jsonl
```

Stop the consumer with Ctrl+C to flush minute aggregates and print the processor summary. The validation results in this repository are from the local processor validation run; Docker Compose is provided so the same producer and consumer can be run against a real broker.

## Repository structure

```text
.
├── .github/workflows/
│   └── ci.yml
├── data/
│   └── sample_events.jsonl
├── docs/
│   ├── architecture.gif
│   └── architecture.png
├── src/pipeline/
│   ├── __init__.py
│   ├── consumer.py
│   ├── processor.py
│   ├── producer.py
│   └── rules.py
├── tests/
│   └── test_pipeline.py
├── validation/
│   ├── results.gif
│   ├── run_validation.py
│   ├── validation-results.json
│   └── validation-results.md
├── docker-compose.yml
├── requirements-dev.txt
└── requirements.txt
```

## What this project demonstrates

- Kafka producer and consumer design with `confluent-kafka`
- Topic design for raw, validated, DLQ, and aggregate streams
- Schema and business-rule validation
- Dead-letter routing with reasons
- Duplicate and replay handling through idempotency keys
- Event-time tumbling windows and watermark-based late-event handling
- Manual offset commits and at-least-once delivery thinking
- Local validation, unit tests, and CI
