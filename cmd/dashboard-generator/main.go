package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"hw1/internal/dashboard"
	"hw1/internal/grafana"
)

func main() {
	application := flag.String("app", "http://app-1:8080", "Application URL")
	address := flag.String("grafana", "http://grafana:3000", "Grafana URL")
	tokenPath := flag.String("token-file", "/run/token/token", "Service account token file")
	flag.Parse()

	if err := run(*application, *address, *tokenPath); err != nil {
		slog.Error("dashboard generation failed", "error", err)
		os.Exit(1)
	}

	slog.Info("dashboard ready", "uid", dashboard.UID)
}

func run(application, address, tokenPath string) error {
	token, err := os.ReadFile(tokenPath)
	if err != nil {
		return err
	}

	client, err := grafana.New(address)
	if err != nil {
		return err
	}

	client.Token = strings.TrimSpace(string(token))
	if client.Token == "" {
		return fmt.Errorf("service account token is empty")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	return dashboard.Generate(ctx, client, application)
}
