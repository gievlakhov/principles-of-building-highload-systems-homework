package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"hw3/internal/config"
	"hw3/internal/consumer"
	"hw3/internal/kafka"
	"hw3/internal/sink"
)

func main() {
	if err := run(); err != nil {
		slog.Error("consumer stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	kafka.EnableLogs()
	pod, err := config.Int("POD", 1)
	if err != nil {
		return err
	}

	delay, err := config.Int("PROCESSING_DELAY_MS", 20)
	if err != nil {
		return err
	}

	pause, err := config.Int("PAUSE_AFTER_SINK_MS", 0)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	store, err := sink.Open(ctx)
	if err != nil {
		return err
	}

	defer store.Pool.Close()

	return consumer.Run(ctx, store, consumer.Config{
		Pod: pod, Delay: time.Duration(delay) * time.Millisecond, Pause: time.Duration(pause) * time.Millisecond,
		Group: config.Env("CONSUMER_GROUP", "events-processor"), Brokers: config.Brokers(), CommitEvery: 10,
	})
}
