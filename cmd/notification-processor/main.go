package main

import (
	"context"
	"log"
	"os/signal"
	"strings"
	"syscall"

	"github.com/joho/godotenv"

	"github.com/CodebyTecs/notification-processor/internal/config"
	"github.com/CodebyTecs/notification-processor/internal/kafka"
	"github.com/CodebyTecs/notification-processor/internal/processor"
	"github.com/CodebyTecs/notification-processor/internal/storage"
)

func main() {
	_ = godotenv.Load(".env")

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("config load: %v", err)
	}

	pool, err := storage.NewPostgres(ctx, cfg.DB)
	if err != nil {
		log.Fatalf("postgres connect: %v", err)
	}
	defer pool.Close()

	repo := storage.NewRepo(pool)
	handler := processor.NewHandler(repo)
	consumer := kafka.NewConsumer(cfg.Kafka, handler)

	log.Printf("started: postgres=%s@%s:%d/%s kafka=%s topic=%s group=%s",
		cfg.DB.User, cfg.DB.Host, cfg.DB.Port, cfg.DB.Name,
		strings.Join(cfg.Kafka.Brokers, ","), cfg.Kafka.Topic, cfg.Kafka.GroupID,
	)

	if err := consumer.Run(ctx); err != nil {
		log.Fatalf("consumer run: %v", err)
	}

	log.Printf("shutdown: consumer stopped")
}
