package main

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"flag"
	"log/slog"
	"os"

	"hw1/internal/grafana"
)

func main() {
	passwordPath := flag.String("password-file", "/run/admin/password", "Grafana admin password file")
	flag.Parse()

	if err := initialize(*passwordPath); err != nil {
		slog.Error("secret initialization failed", "error", err)
		os.Exit(1)
	}
}

func initialize(path string) error {
	value, err := os.ReadFile(path)
	if err == nil && len(value) > 0 {
		return os.Chmod(path, 0o600)
	}

	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}

	var random [32]byte
	if _, err := rand.Read(random[:]); err != nil {
		return err
	}

	return grafana.WriteSecret(path, hex.EncodeToString(random[:]))
}
