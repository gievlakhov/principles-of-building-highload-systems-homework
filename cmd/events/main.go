package main

import (
	"flag"
	"fmt"
	"os"

	"hw4/internal/events"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: events generate|map|aggregate|verify")
	}

	switch args[0] {
	case "generate":
		flags := flag.NewFlagSet("generate", flag.ContinueOnError)
		output := flags.String("output", "events.csv", "CSV output path")
		manifest := flags.String("manifest", "manifest.json", "reference totals path")
		size := flags.Int64("bytes", 256*1024*1024, "minimum CSV size")

		if err := flags.Parse(args[1:]); err != nil {
			return err
		}

		return events.Generate(*output, *manifest, *size)

	case "map":
		return events.Map(os.Stdin, os.Stdout, os.Stderr)

	case "aggregate":
		return events.Aggregate(os.Stdin, os.Stdout)

	case "verify":
		flags := flag.NewFlagSet("verify", flag.ContinueOnError)
		manifest := flags.String("manifest", "manifest.json", "reference totals path")

		if err := flags.Parse(args[1:]); err != nil {
			return err
		}

		return events.Verify(os.Stdin, *manifest, os.Stdout)

	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
}
