package main

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"log/slog"
	"os"
)

func main() {
	if err := run(); err != nil {
		slog.Error("secret initialization failed", "error", err)
		os.Exit(1)
	}
}

func run() error {
	const path = "/run/secrets/postgres-password"
	if err := os.MkdirAll("/run/secrets", 0o750); err != nil {
		return err
	}

	if err := os.Chown("/run/secrets", 1000, 70); err != nil {
		return err
	}

	_, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		var data [24]byte
		if _, err := rand.Read(data[:]); err != nil {
			return err
		}

		if err := os.WriteFile(path, []byte(hex.EncodeToString(data[:])), 0o440); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}

	return os.Chown(path, 1000, 70)
}
