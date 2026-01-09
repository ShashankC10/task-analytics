package config

import (
	"os"
	"strings"
)

// Config captures environment-based settings for Kafka, OpenSearch, and the HTTP API.
type Config struct {
	Kafka      KafkaConfig
	OpenSearch OpenSearchConfig
	HTTP       HTTPConfig
}

type KafkaConfig struct {
	Brokers []string
	Topic   string
	GroupID string
}

type OpenSearchConfig struct {
	Addresses []string
	Username  string
	Password  string
	Index     string
}

type HTTPConfig struct {
	Addr string
}

func Load() Config {
	return Config{
		Kafka: KafkaConfig{
			Brokers: splitAndClean(getEnv("KAFKA_BROKERS", "localhost:9092")),
			Topic:   getEnv("KAFKA_TASK_EVENTS_TOPIC", "task-events"),
			GroupID: getEnv("KAFKA_CONSUMER_GROUP", "task-events-consumer"),
		},
		OpenSearch: OpenSearchConfig{
			Addresses: splitAndClean(getEnv("OPENSEARCH_ADDRESSES", "http://localhost:9200")),
			Username:  os.Getenv("OPENSEARCH_USERNAME"),
			Password:  os.Getenv("OPENSEARCH_PASSWORD"),
			Index:     getEnv("OPENSEARCH_INDEX", "task-events"),
		},
		HTTP: HTTPConfig{
			Addr: getEnv("HTTP_ADDR", ":8080"),
		},
	}
}

func splitAndClean(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func getEnv(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}
