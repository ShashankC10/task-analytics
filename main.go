package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"task-analytics/internal/config"
	"task-analytics/internal/store/opensearch"
	httpapi "task-analytics/internal/transport/http"
	kafkaconsumer "task-analytics/internal/transport/kafka"
)

func main() {
	logger := log.New(os.Stdout, "[task-analytics] ", log.LstdFlags|log.Lmicroseconds)
	cfg := config.Load()

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	store, err := opensearch.NewStore(cfg, logger)
	if err != nil {
		logger.Fatalf("opensearch setup failed: %v", err)
	}

	consumer := kafkaconsumer.NewConsumer(cfg.Kafka, store, logger)
	httpServer := httpapi.NewServer(cfg.HTTP, store, logger)

	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := consumer.Run(ctx); err != nil {
			logger.Printf("kafka consumer stopped: %v", err)
			cancel()
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := httpServer.Start(); err != nil {
			logger.Printf("http server stopped: %v", err)
			cancel()
		}
	}()

	<-ctx.Done()

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()

	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		logger.Printf("http shutdown error: %v", err)
	}
	if err := consumer.Close(); err != nil {
		logger.Printf("consumer close error: %v", err)
	}

	wg.Wait()
	logger.Println("service stopped")
}
