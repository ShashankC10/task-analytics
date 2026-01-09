package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strings"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"

	"task-analytics/internal/config"
	"task-analytics/internal/events"
)

// Handler processes incoming TaskEvents from Kafka.
type Handler interface {
	Handle(context.Context, events.TaskEvent) error
}

type Consumer struct {
	consumer *kafka.Consumer
	topic    string
	handler  Handler
	logger   *log.Logger
}

func NewConsumer(cfg config.KafkaConfig, handler Handler, logger *log.Logger) *Consumer {
	c, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers":        strings.Join(cfg.Brokers, ","),
		"group.id":                 cfg.GroupID,
		"auto.offset.reset":        "earliest",
		"enable.auto.commit":       false,
		"go.events.channel.enable": true,
	})
	if err != nil {
		logger.Fatalf("kafka consumer init failed: %v", err)
	}

	return &Consumer{
		consumer: c,
		topic:    cfg.Topic,
		handler:  handler,
		logger:   logger,
	}
}

func (c *Consumer) Close() error {
	return c.consumer.Close()
}

func (c *Consumer) Run(ctx context.Context) error {
	if err := c.consumer.Subscribe(c.topic, nil); err != nil {
		return fmt.Errorf("subscribe: %w", err)
	}

	for {
		select {
		case <-ctx.Done():
			return nil
		case ev := <-c.consumer.Events():
			switch e := ev.(type) {
			case *kafka.Message:
				var evt events.TaskEvent
				if err := json.Unmarshal(e.Value, &evt); err != nil {
					c.logger.Printf("decode error offset=%d err=%v", e.TopicPartition.Offset, err)
					if _, err := c.consumer.CommitMessage(e); err != nil {
						return fmt.Errorf("commit decode error: %w", err)
					}
					continue
				}

				if err := c.handler.Handle(ctx, evt); err != nil {
					c.logger.Printf("handler error task=%d err=%v", evt.TaskID, err)
				}

				if _, err := c.consumer.CommitMessage(e); err != nil {
					return fmt.Errorf("commit message: %w", err)
				}
			case kafka.Error:
				if e.Code() == kafka.ErrAllBrokersDown {
					return fmt.Errorf("brokers down: %v", e)
				}
				c.logger.Printf("kafka error: %v", e)
			default:
				// ignore other event types
			}
		}
	}
}
