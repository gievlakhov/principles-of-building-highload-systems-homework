package verify

import (
	"testing"

	"hw3/internal/event"
	"hw3/internal/sink"
)

func TestMissingTailAndDLT(t *testing.T) {
	var expected []Expected
	var processed []Processed

	for seq := int64(1); seq <= 3; seq++ {
		value := event.New("test", 1, 1, seq)
		expected = append(expected, Expected{Event: value, Acknowledged: true, Poison: seq == 3})
		if seq < 3 {
			processed = append(processed, Processed{ID: value.ID, UserID: value.UserID, Seq: seq, Order: seq, Position: sink.Position{Topic: "events"}})
		}
	}

	missing := Analyze("test", expected, processed, nil, 2)
	if missing.Missing != 1 || missing.Check("preserved") == nil {
		t.Fatal("missing tail was not detected")
	}

	dead := Dead{Event: expected[2].Event, Poison: true, Position: sink.Position{Topic: "events", Offset: 2}, Reason: "poison", Attempts: "3"}
	report := Analyze("test", expected, processed, []Dead{dead, dead}, 2)
	if err := report.Check("preserved"); err != nil {
		t.Fatal(err)
	}

	if report.DLT != 1 || report.DLTDuplicates != 1 || report.Duplicates != 2 {
		t.Fatalf("incorrect deduplication: %+v", report)
	}

	dead.Attempts = "1"
	if report := Analyze("test", expected, processed, []Dead{dead}, 0); report.Invalid == 0 {
		t.Fatal("invalid DLT metadata accepted")
	}
}

func TestOrderUsesPreviousMaximum(t *testing.T) {
	var expected []Expected
	var processed []Processed

	for seq := int64(1); seq <= 3; seq++ {
		value := event.New("test", 1, 1, seq)
		expected = append(expected, Expected{Event: value, Acknowledged: true})
		order := seq + 1
		if seq == 3 {
			order = 1
		}

		processed = append(processed, Processed{ID: value.ID, UserID: value.UserID, Seq: seq, Order: order, Position: sink.Position{Topic: "events"}})
	}

	report := Analyze("test", expected, processed, nil, 0)
	if report.Violations != 2 || report.Check("preserved") == nil || report.Check("violated") != nil {
		t.Fatalf("unexpected ordering report: %+v", report)
	}
}
