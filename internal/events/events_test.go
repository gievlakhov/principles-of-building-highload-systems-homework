package events

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

func sortedRecords(value string) string {
	lines := strings.Split(strings.TrimSpace(value), "\n")
	sort.Strings(lines)

	return strings.Join(lines, "\n") + "\n"
}

func TestStreamingPipelineAndCombiner(t *testing.T) {
	directory := t.TempDir()
	inputPath := filepath.Join(directory, "events.csv")
	manifestPath := filepath.Join(directory, "manifest.json")

	if err := Generate(inputPath, manifestPath, 1024*1024); err != nil {
		t.Fatal(err)
	}

	input, err := os.ReadFile(inputPath)
	if err != nil {
		t.Fatal(err)
	}

	var mapped bytes.Buffer
	var counters bytes.Buffer

	if err := Map(bytes.NewReader(input), &mapped, &counters); err != nil {
		t.Fatal(err)
	}

	manifestData, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatal(err)
	}

	var manifest Manifest

	if err := json.Unmarshal(manifestData, &manifest); err != nil {
		t.Fatal(err)
	}

	if manifest.Malformed == 0 {
		t.Fatal("fixture did not exercise malformed rows")
	}

	expectedCounter := fmt.Sprintf("reporter:counter:Events,MalformedRows,%d\n", manifest.Malformed)
	if counters.String() != expectedCounter {
		t.Fatalf("got %q, want %q", counters.String(), expectedCounter)
	}

	var direct bytes.Buffer

	if err := Aggregate(strings.NewReader(sortedRecords(mapped.String())), &direct); err != nil {
		t.Fatal(err)
	}

	if err := Verify(strings.NewReader(direct.String()), manifestPath, &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}

	lines := strings.Split(strings.TrimSpace(mapped.String()), "\n")
	var combined bytes.Buffer

	for offset := 0; offset < len(lines); offset += 997 {
		end := min(offset+997, len(lines))
		chunk := sortedRecords(strings.Join(lines[offset:end], "\n"))

		if err := Aggregate(strings.NewReader(chunk), &combined); err != nil {
			t.Fatal(err)
		}
	}

	var reduced bytes.Buffer

	if err := Aggregate(strings.NewReader(sortedRecords(combined.String())), &reduced); err != nil {
		t.Fatal(err)
	}

	if direct.String() != reduced.String() {
		t.Fatal("combiner changed the result")
	}
}

func TestMapperValidationAndFinalLine(t *testing.T) {
	input := strings.Join([]string{
		"broken,row",
		"1,2,purchase,2026-01-01T00:00:00Z,-1.00",
		"1,2,unknown,2026-01-01T00:00:00Z,1.00",
		"1,2,purchase,not-a-date,1.00",
		"1,2,purchase,2026-01-01T00:00:00Z,12.34",
	}, "\n")

	var output bytes.Buffer
	var counters bytes.Buffer

	if err := Map(strings.NewReader(input), &output, &counters); err != nil {
		t.Fatal(err)
	}

	if output.String() != "purchase\t1\t1234\n" || counters.String() != "reporter:counter:Events,MalformedRows,4\n" {
		t.Fatalf("unexpected output %q, counters %q", output.String(), counters.String())
	}
}
