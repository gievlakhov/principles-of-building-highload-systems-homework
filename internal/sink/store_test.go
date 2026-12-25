package sink

import (
	"context"
	"os"
	"sync"
	"testing"

	"hw3/internal/event"

	"github.com/google/uuid"
)

func TestConcurrentDeduplicationAndRecovery(t *testing.T) {
	if os.Getenv("HW3_INTEGRATION") != "1" {
		t.Skip("requires PostgreSQL from docker compose")
	}

	store, err := Open(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(store.Pool.Close)
	run := "test-" + uuid.NewString()
	t.Cleanup(func() {
		for _, table := range []string{"duplicate_counts", "processed_events", "sink_users", "generated_events", "producer_runs"} {
			if _, err := store.Pool.Exec(context.Background(), "DELETE FROM "+table+" WHERE run_id=$1", run); err != nil {
				t.Error(err)
			}
		}
	})

	owner, err := store.LockProducer(t.Context(), run, 1, 2)
	if err != nil {
		t.Fatal(err)
	}

	defer owner.Release()
	defer owner.Conn().Close(context.Background())

	if duplicate, err := store.LockProducer(t.Context(), run, 1, 2); err == nil {
		duplicate.Conn().Close(context.Background())
		duplicate.Release()
		t.Fatal("two producers acquired the same users")
	}

	generated, _, err := store.Generate(t.Context(), run, 1, 2, 10)
	if err != nil {
		t.Fatal(err)
	}

	pending, err := store.Pending(t.Context(), run, 1)
	if err != nil || len(pending) != 2 || pending[0].Event.ID != generated[0].Event.ID {
		t.Fatal("recovery changed event identity")
	}

	if _, finished, err := store.Generate(t.Context(), run, 1, 2, 1); err != nil || !finished {
		t.Fatalf("lowered limit must stop generation: finished=%v error=%v", finished, err)
	}

	var count int64

	if err := store.Pool.QueryRow(t.Context(), "SELECT generated FROM producer_runs WHERE run_id=$1 AND pod=1", run).Scan(&count); err != nil || count != 2 {
		t.Fatalf("generation counter changed: count=%d error=%v", count, err)
	}

	value := event.New(run, 1, 1, 1)
	var workers sync.WaitGroup

	for range 40 {
		workers.Add(1)

		go func() {
			defer workers.Done()

			if _, err := store.Save(t.Context(), value, run, 1, Position{Topic: "events"}); err != nil {
				t.Error(err)
			}
		}()
	}

	workers.Wait()
	var saved, duplicates, writes int64

	if err := store.Pool.QueryRow(t.Context(), "SELECT count(*) FROM processed_events WHERE run_id=$1", run).Scan(&saved); err != nil {
		t.Fatal(err)
	}

	if err := store.Pool.QueryRow(t.Context(), "SELECT attempts FROM duplicate_counts WHERE run_id=$1", run).Scan(&duplicates); err != nil {
		t.Fatal(err)
	}

	if err := store.Pool.QueryRow(t.Context(), "SELECT writes FROM sink_users WHERE run_id=$1", run).Scan(&writes); err != nil {
		t.Fatal(err)
	}

	if saved != 1 || duplicates != 39 || writes != 1 {
		t.Fatalf("saved=%d duplicates=%d writes=%d", saved, duplicates, writes)
	}
}
