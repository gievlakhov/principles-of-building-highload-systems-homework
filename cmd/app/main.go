package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"hw1/internal/config"
	"hw1/internal/items"
	"hw1/pkg/httpmetrics"
)

func main() {
	if err := run(); err != nil {
		slog.Error("application stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	demo, err := strconv.ParseBool(config.Env("DEMO_MODE", "false"))
	if err != nil {
		return err
	}

	metrics, err := httpmetrics.New(httpmetrics.Identity{
		Deployment: config.Env("DEPLOYMENT", "items"),
		Datacenter: config.Env("DATACENTER", "local"),
		Pod:        config.Env("POD", "1"),
	})
	if err != nil {
		return err
	}

	mux := http.NewServeMux()
	if err := items.Register(mux, metrics, items.NewStore(10000), demo); err != nil {
		return err
	}

	mux.Handle("GET /metrics", metrics.Handler())
	mux.HandleFunc("GET /internal/endpoints", metrics.Discovery)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	server := &http.Server{
		Addr:              config.Env("LISTEN_ADDR", ":8080"),
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	result := make(chan error, 1)
	go func() {
		slog.Info("application started", "address", server.Addr, "demo", demo)
		result <- server.ListenAndServe()
	}()

	select {
	case err := <-result:
		return err
	case <-ctx.Done():
	}

	shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := server.Shutdown(shutdown); err != nil {
		return err
	}

	if err := <-result; !errors.Is(err, http.ErrServerClosed) {
		return err
	}

	return nil
}
