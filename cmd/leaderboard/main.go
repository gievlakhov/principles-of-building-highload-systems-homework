package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"hw4/internal/leaderboard"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)

		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: leaderboard load|check [flags]")
	}

	flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
	options := leaderboard.Options{}
	flags.StringVar(&options.Address, "addr", "localhost:6379", "Redis address")
	flags.StringVar(&options.Key, "key", "hw4:leaderboard", "leaderboard key; load resets this key")
	flags.StringVar(&options.Snapshot, "snapshot", "artifacts/redis/snapshot.json", "snapshot path")
	flags.IntVar(&options.Users, "users", 10000, "number of participants")
	flags.IntVar(&options.Updates, "updates", 20000, "number of ZADD operations")
	flags.IntVar(&options.Workers, "workers", 16, "parallel workers")

	if err := flags.Parse(args[1:]); err != nil {
		return err
	}

	if options.Workers <= 0 {
		return fmt.Errorf("workers must be positive")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	switch args[0] {
	case "load":
		return leaderboard.Load(ctx, options)

	case "check":
		return leaderboard.Check(ctx, options)

	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
}
