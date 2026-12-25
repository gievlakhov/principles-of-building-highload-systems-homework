package loadgen

import (
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestLoadRespectsConcurrencyAndDuration(t *testing.T) {
	var active atomic.Int64
	var maximum atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		current := active.Add(1)
		defer active.Add(-1)

		for old := maximum.Load(); current > old; old = maximum.Load() {
			if maximum.CompareAndSwap(old, current) {
				break
			}
		}

		select {
		case <-r.Context().Done():
			return
		case <-time.After(20 * time.Millisecond):
		}

		if r.Method == "POST" {
			w.WriteHeader(http.StatusCreated)
		}

		json.NewEncoder(w).Encode(map[string]any{"id": 1, "name": "load item"})
	}))
	defer server.Close()

	config := Config{Targets: []string{server.URL}, StartRPS: 1000, TargetRPS: 1000, Workers: 3, Duration: 300 * time.Millisecond}
	var stats Stats

	if err := Run(t.Context(), config, &stats); err != nil {
		t.Fatal(err)
	}

	if maximum.Load() > 3 || maximum.Load() < 2 || stats.Requests.Load() < 5 || stats.Dropped.Load() == 0 {
		t.Fatalf("max concurrency = %d, completed = %d, dropped = %d", maximum.Load(), stats.Requests.Load(), stats.Dropped.Load())
	}

	if stats.Errors.Load() != 0 {
		t.Fatalf("unexpected HTTP errors: %d", stats.Errors.Load())
	}
}

func TestRampAndValidation(t *testing.T) {
	config := Config{Targets: []string{"http://localhost:8080"}, StartRPS: 1, TargetRPS: 31, Ramp: time.Minute, Workers: 2}

	for elapsed, expected := range map[time.Duration]float64{
		0: 1, 30 * time.Second: 16, time.Minute: 31, 2 * time.Minute: 31,
	} {
		if actual := config.Rate(elapsed); actual != expected {
			t.Errorf("rate at %s = %f, want %f", elapsed, actual, expected)
		}
	}

	for _, value := range []float64{-1, 0, math.NaN(), math.Inf(1), 10001} {
		invalid := config
		invalid.TargetRPS = value
		if err := invalid.Validate(); err == nil {
			t.Errorf("accepted target RPS %f", value)
		}
	}
}
