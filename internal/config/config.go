package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
)

func Env(name, fallback string) string {
	if value, ok := os.LookupEnv(name); ok {
		return value
	}

	return fallback
}

func Int(name string, fallback int) (int, error) {
	value, err := strconv.Atoi(Env(name, strconv.Itoa(fallback)))
	if err != nil || value < 0 {
		return 0, fmt.Errorf("invalid %s", name)
	}

	return value, nil
}

func Brokers() []string {
	return strings.Split(Env("KAFKA_BROKERS", "kafka-1:9092,kafka-2:9092,kafka-3:9092"), ",")
}
