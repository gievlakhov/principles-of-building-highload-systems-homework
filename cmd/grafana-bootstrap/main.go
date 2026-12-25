package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"strings"
	"time"

	"hw1/internal/grafana"
)

func main() {
	address := flag.String("grafana", "http://grafana:3000", "Grafana URL")
	passwordPath := flag.String("password-file", "/run/admin/password", "Admin password file")
	tokenPath := flag.String("token-file", "/run/token/token", "Service account token file")
	flag.Parse()

	if err := run(*address, *passwordPath, *tokenPath); err != nil {
		slog.Error("Grafana bootstrap failed", "error", err)
		os.Exit(1)
	}

	slog.Info("Grafana service account ready")
}

func run(address, passwordPath, tokenPath string) error {
	password, err := os.ReadFile(passwordPath)
	if err != nil {
		return err
	}

	client, err := grafana.New(address)
	if err != nil {
		return err
	}

	client.Password = strings.TrimSpace(string(password))
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	return grafana.Bootstrap(ctx, client, tokenPath)
}
