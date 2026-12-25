package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"hw1/internal/loadgen"
)

func main() {
	var config loadgen.Config
	targets := flag.String("targets", "http://app-1:8080,http://app-2:8080", "Comma-separated application URLs")
	flag.Float64Var(&config.StartRPS, "start-rps", 1, "Initial requests per second")
	flag.Float64Var(&config.TargetRPS, "rps", 30, "Target requests per second")
	flag.DurationVar(&config.Ramp, "ramp", time.Minute, "Ramp duration")
	flag.DurationVar(&config.Duration, "duration", 0, "Run duration, zero means unlimited")
	flag.IntVar(&config.Workers, "workers", 16, "Concurrent request limit")
	flag.Float64Var(&config.ErrorRate, "errors", 0.15, "Fraction of intentionally failing requests")
	flag.Parse()
	config.Targets = strings.Split(*targets, ",")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var stats loadgen.Stats

	if err := loadgen.Run(ctx, config, &stats); err != nil {
		slog.Error("load generator failed", "error", err)
		os.Exit(1)
	}

	slog.Info("load generator stopped", "requests", stats.Requests.Load(), "errors", stats.Errors.Load(), "transport_errors", stats.Transport.Load(), "dropped", stats.Dropped.Load())
}
