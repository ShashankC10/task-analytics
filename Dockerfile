FROM golang:1.21-bookworm AS builder

WORKDIR /app

# Install librdkafka build deps
RUN apt-get update && apt-get install -y --no-install-recommends \
    librdkafka-dev \
    pkg-config && \
    rm -rf /var/lib/apt/lists/*

COPY go.mod go.sum ./ 
RUN go mod download

COPY . .

# Build static-ish binary (still links librdkafka). Build for host arch to avoid cross-compiling CGO.
RUN CGO_ENABLED=1 GOCACHE=/tmp/.gocache \
    go build -o /app/bin/task-analytics .

FROM debian:bookworm-slim

WORKDIR /app

ENV KAFKA_BROKERS=kafka:29092 \
    KAFKA_TASK_EVENTS_TOPIC=task-events \
    KAFKA_CONSUMER_GROUP=task-events-consumer \
    OPENSEARCH_ADDRESSES=http://opensearch:9200 \
    OPENSEARCH_INDEX=task-events \
    HTTP_ADDR=:8080

# Install runtime deps for librdkafka
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    librdkafka1 && \
    rm -rf /var/lib/apt/lists/*

COPY --from=builder /app/bin/task-analytics /app/task-analytics
COPY --from=builder /app/opensearch/index-mapping.json /app/opensearch/index-mapping.json

EXPOSE 8080

ENTRYPOINT ["/app/task-analytics"]
