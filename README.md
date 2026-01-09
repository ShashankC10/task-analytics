# Task Analytics Service

Ingests `TaskEvent` messages from Kafka, stores them in OpenSearch, and exposes an HTTP API for querying events.

## Prerequisites
- Go 1.21+
- `librdkafka` installed (required by confluent-kafka-go)
- Docker + Docker Compose (for local Kafka/OpenSearch)

## Quick start (local)
```bash
# bring up infra (Kafka/OpenSearch/Postgres/Kafka UI) from platform compose
docker compose -f docker-compose-platform.yml up -d

# start the analytics service container (exposes port 8081 -> 8080)
docker compose up -d task-analytics

# envs for local `go run` (or copy .env.example to .env)
export KAFKA_BROKERS=localhost:9092
export KAFKA_TASK_EVENTS_TOPIC=task-events
export KAFKA_CONSUMER_GROUP=task-events-consumer
export OPENSEARCH_ADDRESSES=http://localhost:9200
export OPENSEARCH_INDEX=task-events
export HTTP_ADDR=:8080

# run service
GOCACHE=$(pwd)/.gocache go run .
```

## HTTP API
- `GET /healthz` – liveness probe.
- `GET /events` – query events with optional `taskId`, `action`, `fromStatus`, `toStatus`, `priority`, `limit`.
- `GET /openapi.yaml` – OpenAPI spec (served by the service).

Container ports:
- task-analytics: host `8081` → container `8080`
- Kafka UI: `http://localhost:8082`
- OpenSearch: `http://localhost:9200`

## Kafka consumer
- Consumes from `KAFKA_TASK_EVENTS_TOPIC` using group `KAFKA_CONSUMER_GROUP`.
- Manual commits after successful handler invocation.

## OpenSearch
- Index auto-created on startup using `opensearch/index-mapping.json`.
- Query filters are term-based; pagination is basic (`limit`, default 50) and sorted by `createdAt` desc.

## Data flow
- Java task service → Kafka topic `task-events`
- `task-analytics` (Go consumer) reads `task-events`, and indexes into OpenSearch `task-events`
- HTTP API on `task-analytics` reads from OpenSearch:
  - `/events` → query with filters
  - `/openapi.yaml` → OpenAPI spec

## Environment variables
See `.env.example` for all supported envs (Kafka, OpenSearch, HTTP).

## Notes
- The mapping file is loaded relative to the executable; during development, it also falls back to `opensearch/index-mapping.json` in the repo root.
- For secure Kafka/OpenSearch, set the appropriate credentials/SSL config (not wired yet—add SASL/SSL/TLS as needed).
