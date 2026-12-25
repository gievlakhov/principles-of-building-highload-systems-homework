package main

import (
	"fmt"
	"os"
	"time"

	"hw3/internal/config"
	"hw3/internal/kafka"

	"github.com/IBM/sarama"
)

func main() {
	fmt.Printf("%s %s\n", config.Env("GITHUB_LOGIN", "gievlakhov"), time.Now().UTC().Format("2006-01-02T15:04:05.000Z07:00"))
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "cluster inspection unavailable: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	client, err := sarama.NewClient(config.Brokers(), kafka.Config("inspect"))
	if err != nil {
		return err
	}

	defer client.Close()

	status, err := kafka.Inspect(client, config.Env("CONSUMER_GROUP", "events-processor"))
	if err != nil {
		return err
	}

	status.Print(os.Stdout)

	return nil
}
