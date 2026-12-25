package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"hw3/internal/config"
	"hw3/internal/kafka"
	"hw3/internal/producer"
	"hw3/internal/sink"
)

func main() {
	if err := run(); err != nil {
		slog.Error("producer stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	kafka.EnableLogs()
	settings := producer.Config{Run: config.Env("RUN_ID", "baseline"), KeyMode: config.Env("KEY_MODE", "user_id"), Brokers: config.Brokers()}
	var err error

	for _, field := range []struct {
		name     string
		fallback int
		target   *int
	}{
		{"POD", 1, &settings.Pod}, {"USERS_PER_PRODUCER", 6, &settings.Users},
		{"PRODUCER_RPS", 20, &settings.RPS}, {"EVENTS_PER_PRODUCER", 0, &settings.Limit},
	} {
		*field.target, err = config.Int(field.name, field.fallback)
		if err != nil {
			return err
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	store, err := sink.Open(ctx)
	if err != nil {
		return err
	}

	defer store.Pool.Close()

	return producer.Run(ctx, store, settings)
}
