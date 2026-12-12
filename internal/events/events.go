package events

import (
	"bufio"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"
)

var eventTypes = []string{"view", "click", "add_to_cart", "purchase", "refund"}

type Total struct {
	Count int64 `json:"count"`
	Cents int64 `json:"cents"`
}

type Manifest struct {
	Bytes     int64            `json:"bytes"`
	Rows      int64            `json:"rows"`
	Malformed int64            `json:"malformed"`
	Totals    map[string]Total `json:"totals"`
}

func Generate(output string, manifestPath string, targetBytes int64) error {
	if targetBytes <= 0 {
		return fmt.Errorf("target size must be positive")
	}

	file, err := os.Create(output + ".tmp")
	if err != nil {
		return err
	}

	defer file.Close()
	defer os.Remove(output + ".tmp")

	writer := bufio.NewWriterSize(file, 1024*1024)
	random := rand.New(rand.NewSource(42))
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	manifest := Manifest{
		Totals: make(map[string]Total),
	}

	for manifest.Bytes < targetBytes {
		manifest.Rows++

		var line string

		if manifest.Rows%10000 == 0 {
			line = "broken,row\n"
			manifest.Malformed++
		} else {
			eventType := eventTypes[random.Intn(len(eventTypes))]
			cents := random.Int63n(100000)

			if eventType == "view" || eventType == "click" {
				cents = 0
			}

			producedAt := start.Add(time.Duration(random.Intn(90*24*3600)) * time.Second)
			line = fmt.Sprintf("%d,%d,%s,%s,%d.%02d\n",
				manifest.Rows,
				random.Intn(100000)+1,
				eventType,
				producedAt.Format(time.RFC3339),
				cents/100,
				cents%100,
			)

			total := manifest.Totals[eventType]
			total.Count++
			total.Cents += cents
			manifest.Totals[eventType] = total
		}

		written, err := writer.WriteString(line)
		if err != nil {
			return err
		}

		manifest.Bytes += int64(written)
	}

	if err := writer.Flush(); err != nil {
		return err
	}

	if err := file.Close(); err != nil {
		return err
	}

	if err := os.Rename(output+".tmp", output); err != nil {
		return err
	}

	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return err
	}

	return os.WriteFile(manifestPath, append(data, '\n'), 0o644)
}

func parseEvent(line string) (string, int64, error) {
	reader := csv.NewReader(strings.NewReader(line))
	reader.FieldsPerRecord = 5
	fields, err := reader.Read()
	if err != nil {
		return "", 0, err
	}

	for _, value := range fields[:2] {
		id, err := strconv.ParseUint(value, 10, 64)
		if err != nil || id == 0 {
			return "", 0, fmt.Errorf("invalid ID: %q", value)
		}
	}

	validType := false

	for _, eventType := range eventTypes {
		if fields[2] == eventType {
			validType = true
			break
		}
	}

	if !validType {
		return "", 0, fmt.Errorf("unknown event type: %q", fields[2])
	}

	if _, err := time.Parse(time.RFC3339, fields[3]); err != nil {
		return "", 0, err
	}

	parts := strings.Split(fields[4], ".")
	if len(parts) != 2 || len(parts[1]) != 2 || len(parts[0]) == 0 {
		return "", 0, fmt.Errorf("invalid amount: %q", fields[4])
	}

	for _, digit := range parts[0] + parts[1] {
		if digit < '0' || digit > '9' {
			return "", 0, fmt.Errorf("invalid amount: %q", fields[4])
		}
	}

	cents, err := strconv.ParseInt(parts[0]+parts[1], 10, 64)
	if err != nil || cents > 999999999999 {
		return "", 0, fmt.Errorf("amount out of range: %q", fields[4])
	}

	return fields[2], cents, nil
}

func Map(input io.Reader, output io.Writer, counters io.Writer) error {
	scanner := bufio.NewScanner(input)
	scanner.Buffer(make([]byte, 4096), 1024*1024)
	writer := bufio.NewWriter(output)
	var malformed int64

	for scanner.Scan() {
		eventType, cents, err := parseEvent(scanner.Text())
		if err != nil {
			malformed++
			continue
		}

		if _, err := fmt.Fprintf(writer, "%s\t1\t%d\n", eventType, cents); err != nil {
			return err
		}
	}

	if err := scanner.Err(); err != nil {
		return err
	}

	if _, err := fmt.Fprintf(counters, "reporter:counter:Events,MalformedRows,%d\n", malformed); err != nil {
		return err
	}

	return writer.Flush()
}

func Aggregate(input io.Reader, output io.Writer) error {
	scanner := bufio.NewScanner(input)
	writer := bufio.NewWriter(output)
	var current string
	var total Total

	for scanner.Scan() {
		key, value, err := parseTotal(scanner.Text())
		if err != nil {
			return err
		}

		if current != "" && key != current {
			if err := writeTotal(writer, current, total); err != nil {
				return err
			}

			total = Total{}
		}

		current = key
		total.Count += value.Count
		total.Cents += value.Cents
	}

	if err := scanner.Err(); err != nil {
		return err
	}

	if current != "" {
		if err := writeTotal(writer, current, total); err != nil {
			return err
		}
	}

	return writer.Flush()
}

func parseTotal(line string) (string, Total, error) {
	fields := strings.Split(line, "\t")
	if len(fields) != 3 || fields[0] == "" {
		return "", Total{}, fmt.Errorf("invalid aggregate: %q", line)
	}

	count, err := strconv.ParseInt(fields[1], 10, 64)
	if err != nil || count <= 0 {
		return "", Total{}, fmt.Errorf("invalid count: %q", fields[1])
	}

	cents, err := strconv.ParseInt(fields[2], 10, 64)
	if err != nil || cents < 0 {
		return "", Total{}, fmt.Errorf("invalid cents: %q", fields[2])
	}

	total := Total{
		Count: count,
		Cents: cents,
	}

	return fields[0], total, nil
}

func writeTotal(writer io.Writer, key string, total Total) error {
	_, err := fmt.Fprintf(writer, "%s\t%d\t%d\n", key, total.Count, total.Cents)

	return err
}

func Verify(input io.Reader, manifestPath string, output io.Writer) error {
	data, err := os.ReadFile(manifestPath)
	if err != nil {
		return err
	}

	var manifest Manifest

	if err := json.Unmarshal(data, &manifest); err != nil {
		return err
	}

	actual := make(map[string]Total)
	scanner := bufio.NewScanner(input)

	for scanner.Scan() {
		key, total, err := parseTotal(scanner.Text())
		if err != nil {
			return err
		}

		if _, exists := actual[key]; exists {
			return fmt.Errorf("duplicate key %q", key)
		}

		actual[key] = total
	}

	if err := scanner.Err(); err != nil {
		return err
	}

	if len(actual) != len(manifest.Totals) {
		return fmt.Errorf("unexpected number of event types: %d", len(actual))
	}

	keys := make([]string, 0, len(manifest.Totals))

	for key, expected := range manifest.Totals {
		if actual[key] != expected {
			return fmt.Errorf("%s: got %+v, expected %+v", key, actual[key], expected)
		}

		keys = append(keys, key)
	}

	sort.Strings(keys)

	for _, key := range keys {
		total := actual[key]
		fmt.Fprintf(output, "%s\tcount=%d\tamount=%d.%02d\n", key, total.Count, total.Cents/100, total.Cents%100)
	}

	fmt.Fprintf(output, "PASS: aggregates match generator; expected malformed rows=%d\n", manifest.Malformed)

	return nil
}
