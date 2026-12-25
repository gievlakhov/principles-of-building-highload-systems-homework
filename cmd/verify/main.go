package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"hw3/internal/config"
	"hw3/internal/kafka"
	"hw3/internal/sink"
	"hw3/internal/verify"

	"github.com/IBM/sarama"
)

func main() {
	fmt.Printf("%s %s\n", config.Env("GITHUB_LOGIN", "gievlakhov"), time.Now().UTC().Format("2006-01-02T15:04:05.000Z07:00"))
	run := flag.String("run", config.Env("RUN_ID", "baseline"), "Run ID")
	order := flag.String("order", "preserved", "Expected ordering: preserved, violated or any")
	wait := flag.Duration("wait", 3*time.Minute, "Drain timeout")
	flag.Parse()

	if err := check(*run, *order, *wait); err != nil {
		fmt.Fprintf(os.Stderr, "FAIL: %v\n", err)
		os.Exit(1)
	}

	fmt.Println("PASS: all generated events accounted for; ordering matches expectation")
}

func check(run, order string, timeout time.Duration) error {
	if order != "preserved" && order != "violated" && order != "any" || timeout <= 0 {
		return fmt.Errorf("invalid verification options")
	}

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	store, err := sink.Open(ctx)
	if err != nil {
		return err
	}

	defer store.Pool.Close()

	client, err := sarama.NewClient(config.Brokers(), kafka.Config("verify"))
	if err != nil {
		return err
	}

	defer client.Close()

	status, err := verify.Wait(ctx, store, client, config.Env("CONSUMER_GROUP", "events-processor"), run)
	if err != nil {
		return err
	}

	status.Print(os.Stdout)
	expected, processed, duplicates, err := verify.ReadSink(ctx, store, run)
	if err != nil {
		return err
	}

	dead, err := verify.ReadDLT(ctx, client, run)
	if err != nil {
		return err
	}

	if err := verify.CheckSources(ctx, client, processed, dead); err != nil {
		return err
	}

	report := verify.Analyze(run, expected, processed, dead, duplicates)
	report.Print(os.Stdout)

	return report.Check(order)
}
