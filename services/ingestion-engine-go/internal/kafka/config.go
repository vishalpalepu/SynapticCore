package kafka

import (
	"os"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"
)

type Config struct {
	Brokers            []string
	RawTopic           string
	ExtractedTopic     string
	ConsumerGroupRaw   string
	ConsumerGroupGraph string
	Dialer             *kafka.Dialer
}

func firstEnv(fallback string, keys ...string) string {
	for _, key := range keys {
		if val := strings.TrimSpace(os.Getenv(key)); val != "" {
			return val
		}
	}
	return fallback
}

func LoadConfig() *Config {
	rawBrokers := firstEnv("localhost:9092", "KAFKA_BROKERS")
	parts := strings.Split(rawBrokers, ",")
	brokers := make([]string, 0, len(parts))
	for _, b := range parts {
		if trimmed := strings.TrimSpace(b); trimmed != "" {
			brokers = append(brokers, trimmed)
		}
	}
	if len(brokers) == 0 {
		brokers = []string{"localhost:9092"}
	}

	rawGroup := firstEnv("synaptic-raw-group", "RAW_CONSUMER_GROUP", "KAFKA_GROUP_ID")
	graphGroup := firstEnv("", "GRAPH_CONSUMER_GROUP")
	if graphGroup == "" {
		if base := strings.TrimSpace(os.Getenv("KAFKA_GROUP_ID")); base != "" {
			graphGroup = base + "-graph"
		} else {
			graphGroup = "synaptic-graph-group"
		}
	}

	dialer := &kafka.Dialer{
		Timeout:   10 * time.Second,
		DualStack: true,
	}

	return &Config{
		Brokers:            brokers,
		RawTopic:           firstEnv("raw-documents", "RAW_TOPIC", "KAFKA_RAW_TOPIC"),
		ExtractedTopic:     firstEnv("extracted-triples", "EXTRACTED_TOPIC", "KAFKA_TRIPLE_TOPIC"),
		ConsumerGroupRaw:   rawGroup,
		ConsumerGroupGraph: graphGroup,
		Dialer:             dialer,
	}
}
