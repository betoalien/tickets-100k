# tickets-100k

A hands-on architecture project exploring how to handle **100,000 requests per second (RPS)** during a real-world flash-sale scenario: a concert ticket drop at midnight.

This repository is built **manually, step by step, without AI coding agents**. Every line of code, configuration file, and CLI command is written deliberately to understand how each component behaves under pressure—and how it breaks.

## Core Thesis

This project started from a discussion on X about which web framework can handle 100k RPS (`Node.js + Express`, `Python + FastAPI`, `Go + Gin`, `Java + Spring Boot`).

At 100k RPS, the web framework is just a thin reception layer. The real challenge is how you absorb the thundering herd, decouple traffic spikes, deduplicate requests, and arbitrate finite inventory without collapsing or overselling.

## Architecture & Data Flow

```text
Users (~100k RPS burst)
    -> API: Go + Gin (validation, Redis idempotency & shaping)
    -> Kafka: ticket-commands (partitioned by zone_id)
    -> Kafka Streams (single arbiter for inventory & state machine)
    -> Kafka: ticket-events
    -> Kafka Connect (Debezium 3.0.0.Final)
    -> PostgreSQL (final durable record) + Redis (status lookup)
```

### Target State Machine

- `SOLICITADO` -> If inventory is available, moves to `APARTADO` (5-minute checkout hold).
- `APARTADO` -> If payment starts before expiration, moves to `PAGANDO` with a short grace window for late bank confirmations.
- `PAGANDO` -> `PAGADO` on approval, or `EXPIRADO` / controlled release on decline or timeout (with reconciliation handling for late approvals to prevent double-selling).
- **Two layers of idempotency:**
  1. **HTTP layer (Redis `SET NX`):** stops immediate double-clicks and retry storms from generating duplicate requests.
  2. **Event layer (stable UUID + PostgreSQL `ON CONFLICT DO NOTHING`):** ensures *at-least-once* retries in Kafka never duplicate a fulfilled ticket.

## Tech Stack

- **API Layer (native on macOS Apple Silicon):** `Go 1.27.5` (`darwin/arm64`) + `Gin`
- **Event Streaming & Infrastructure (Docker Compose):**
  - **Redis** (`redis:alpine`) — short-TTL idempotency locks (`SET NX`) and queue/status lookups
  - **Apache Kafka** (`apache/kafka:latest`, KRaft mode) — durable command/event bus partitioned by `zone_id`
  - **Kafka Streams** *(upcoming, containerized JVM)* — single inventory arbiter and state machine
  - **Kafka Connect** (`debezium/connect:3.0.0.Final`) — event sink orchestration
  - **PostgreSQL** (`postgres:alpine`) — final record and idempotent persistence

## Current Status

### Completed & Verified

- [x] Architecture blueprint and state machine diagram validated.
- [x] Docker Compose stack running healthy (Redis, PostgreSQL, Kafka, Kafka Connect `debezium/connect:3.0.0.Final`).
- [x] Kafka topics created: `ticket-commands` and `ticket-events` (12 partitions, replication factor 1).
- [x] Go + Gin API (`cmd/api/main.go`) running locally:
  - `GET /health` checking live Redis connectivity (`PING`).
  - `POST /reservations` validating JSON payloads (`event_id`, `zone_id`, `user_id`, `qty` 1–4).
  - HTTP idempotency via Redis `SET NX` (`idem:<event_id>:<zone_id>:<user_id>`, `15s` TTL): returns `202 Accepted` on first attempt, `409 Conflict` on immediate duplicate.
  - Kafka producer (`segmentio/kafka-go`) publishing to `ticket-commands` with `Balancer: &kafka.Hash{}` keyed by `zone_id`, `BatchTimeout: 10ms`, and `RequiredAcks: kafka.RequireOne`.
  - Redis lock rollback (`rdb.Del`) if Kafka write fails.
  - Graceful shutdown handling with `signal.NotifyContext`.
- [x] End-to-end smoke test verified: `POST /reservations` returns `202 Accepted` and `kafka-console-consumer.sh` receives the keyed JSON message in `ticket-commands`.

### Next Steps

- [ ] **Kafka Streams skeleton (`streams/`):** containerized JVM app connecting to `kafka:9092`, reading `ticket-commands`, and reaching `RUNNING` state.
- [ ] **Inventory & state transitions:** implement `APARTADO` / `PAGANDO` / `PAGADO` logic with RocksDB state stores and explicit grace-window timestamps.
- [ ] **Kafka Connect sink:** persist confirmed events into PostgreSQL idempotently.
- [ ] **Load testing & observability:** benchmark bottlenecks, lag, and backpressure under simulated bursts.

## Quick Start (Current Milestone)

1. Start the infrastructure:

   ```bash
   docker compose up -d
   ```

2. Run the Go API:

   ```bash
   cd cmd/api
   go run .
   ```

3. Watch `ticket-commands` in another terminal:

   ```bash
   docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
     --bootstrap-server localhost:9092 \
     --topic ticket-commands \
     --from-beginning \
     --formatter-property print.key=true
   ```

4. Send a test reservation:

   ```bash
   curl -i -X POST http://localhost:8080/reservations \
     -H "Content-Type: application/json" \
     -d '{"event_id":"evt-01","zone_id":"zona-a","user_id":"u-124","qty":2}'
   ```

## Let's Connect

If you have feedback on the architecture, want to discuss high-throughput systems, or just want to say hello, feel free to write to me at [**iam@albertocardenas.com**](mailto:iam@albertocardenas.com).
