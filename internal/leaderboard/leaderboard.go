package leaderboard

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

type Options struct {
	Address  string
	Key      string
	Users    int
	Updates  int
	Workers  int
	Snapshot string
}

type Entry struct {
	Member string  `json:"member"`
	Score  float64 `json:"score"`
}

type Snapshot struct {
	Key     string  `json:"key"`
	Entries []Entry `json:"entries"`
}

type operation struct {
	Member string
	Score  float64
	Read   bool
}

type measurement struct {
	Elapsed time.Duration
	Read    bool
	Err     error
}

type Metrics struct {
	Operations int     `json:"operations"`
	Updates    int     `json:"updates"`
	Reads      int     `json:"reads"`
	Errors     int     `json:"errors"`
	Seconds    float64 `json:"seconds"`
	OpsPerSec  float64 `json:"ops_per_second"`
	P50Millis  float64 `json:"p50_ms"`
	P95Millis  float64 `json:"p95_ms"`
	P99Millis  float64 `json:"p99_ms"`
}

func newClient(options Options) *redis.Client {
	return redis.NewClient(&redis.Options{
		Addr:         options.Address,
		PoolSize:     options.Workers,
		MaxRetries:   -1,
		DialTimeout:  5 * time.Second,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 5 * time.Second,
	})
}

func makeOperations(users int, updates int) ([]operation, map[string]float64) {
	random := rand.New(rand.NewSource(42))
	operations := make([]operation, updates)
	expected := make(map[string]float64, users)

	for index := range operations {
		user := index % users
		if index >= users {
			user = random.Intn(users)
		}

		member := fmt.Sprintf("user:%05d", user+1)
		score := float64(random.Intn(1000000) + 1)
		operations[index] = operation{
			Member: member,
			Score:  score,
			Read:   index%10 == 0,
		}

		if score > expected[member] {
			expected[member] = score
		}
	}

	return operations, expected
}

func worker(ctx context.Context, client *redis.Client, key string, jobs <-chan operation, results chan<- measurement) {
	for job := range jobs {
		start := time.Now()
		err := client.ZAddArgs(ctx, key, redis.ZAddArgs{
			GT: true,
			Members: []redis.Z{
				{
					Score:  job.Score,
					Member: job.Member,
				},
			},
		}).Err()

		results <- measurement{
			Elapsed: time.Since(start),
			Err:     err,
		}

		if job.Read {
			start := time.Now()
			err := client.ZRevRangeWithScores(ctx, key, 0, 9).Err()

			results <- measurement{
				Elapsed: time.Since(start),
				Read:    true,
				Err:     err,
			}
		}
	}
}

func Load(ctx context.Context, options Options) error {
	if options.Users < 1 || options.Updates < options.Users || options.Workers < 1 {
		return fmt.Errorf("require users > 0, updates >= users, workers > 0")
	}

	client := newClient(options)
	defer client.Close()

	if err := client.Ping(ctx).Err(); err != nil {
		return err
	}

	if err := client.Del(ctx, options.Key).Err(); err != nil {
		return err
	}

	operations, expected := makeOperations(options.Users, options.Updates)
	jobs := make(chan operation, options.Workers)
	results := make(chan measurement, options.Workers*2)
	var workers sync.WaitGroup
	start := time.Now()

	for range options.Workers {
		workers.Add(1)

		go func() {
			defer workers.Done()

			worker(ctx, client, options.Key, jobs, results)
		}()
	}

	go func() {
		defer close(jobs)

		for _, job := range operations {
			jobs <- job
		}
	}()

	go func() {
		workers.Wait()
		close(results)
	}()

	metrics := Metrics{}
	latencies := make([]time.Duration, 0, options.Updates+options.Updates/10+1)
	var firstError error

	for result := range results {
		metrics.Operations++
		latencies = append(latencies, result.Elapsed)

		if result.Read {
			metrics.Reads++
		} else {
			metrics.Updates++
		}

		if result.Err != nil {
			metrics.Errors++

			if firstError == nil {
				firstError = result.Err
			}
		}
	}

	metrics.Seconds = time.Since(start).Seconds()
	metrics.OpsPerSec = float64(metrics.Operations) / metrics.Seconds
	sort.Slice(latencies, func(left int, right int) bool {
		return latencies[left] < latencies[right]
	})

	metrics.P50Millis = percentileMillis(latencies, 0.50)
	metrics.P95Millis = percentileMillis(latencies, 0.95)
	metrics.P99Millis = percentileMillis(latencies, 0.99)

	if err := writeJSON(filepath.Join(filepath.Dir(options.Snapshot), "metrics.json"), metrics); err != nil {
		return err
	}

	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")

	if err := encoder.Encode(metrics); err != nil {
		return err
	}

	if firstError != nil {
		return fmt.Errorf("load failed (%d errors): %w", metrics.Errors, firstError)
	}

	entries, err := readEntries(ctx, client, options.Key)
	if err != nil {
		return err
	}

	if len(entries) != len(expected) {
		return fmt.Errorf("got %d participants, expected %d", len(entries), len(expected))
	}

	for _, entry := range entries {
		if score, exists := expected[entry.Member]; !exists || score != entry.Score {
			return fmt.Errorf("unexpected result for %s: %v", entry.Member, entry.Score)
		}
	}

	snapshot := Snapshot{
		Key:     options.Key,
		Entries: entries,
	}

	if err := writeJSON(options.Snapshot, snapshot); err != nil {
		return err
	}

	fmt.Printf("PASS: all %d scores match the maximum submitted scores\n", len(entries))
	printTop(entries)

	return nil
}

func Check(ctx context.Context, options Options) error {
	data, err := os.ReadFile(options.Snapshot)
	if err != nil {
		return err
	}

	var snapshot Snapshot

	if err := json.Unmarshal(data, &snapshot); err != nil {
		return err
	}

	if snapshot.Key != options.Key || len(snapshot.Entries) == 0 {
		return fmt.Errorf("snapshot is empty or belongs to a different key")
	}

	client := newClient(options)
	defer client.Close()

	entries, err := readEntries(ctx, client, options.Key)
	if err != nil {
		return err
	}

	if len(entries) != len(snapshot.Entries) {
		return fmt.Errorf("got %d participants, snapshot has %d", len(entries), len(snapshot.Entries))
	}

	for index, expected := range snapshot.Entries {
		if entries[index] != expected {
			return fmt.Errorf("snapshot mismatch at position %d: got %+v, expected %+v", index, entries[index], expected)
		}
	}

	fmt.Printf("PASS: all %d participants and scores match the saved snapshot\n", len(entries))
	printTop(entries)

	return nil
}

func readEntries(ctx context.Context, client *redis.Client, key string) ([]Entry, error) {
	values, err := client.ZRevRangeWithScores(ctx, key, 0, -1).Result()
	if err != nil {
		return nil, err
	}

	entries := make([]Entry, 0, len(values))

	for _, value := range values {
		entries = append(entries, Entry{
			Member: fmt.Sprint(value.Member),
			Score:  value.Score,
		})
	}

	return entries, nil
}

func percentileMillis(sorted []time.Duration, quantile float64) float64 {
	index := int(math.Ceil(float64(len(sorted))*quantile)) - 1

	return float64(sorted[max(index, 0)]) / float64(time.Millisecond)
}

func printTop(entries []Entry) {
	fmt.Println("Rank\tParticipant\tScore")

	for index, entry := range entries[:min(10, len(entries))] {
		fmt.Printf("%d\t%s\t%.0f\n", index+1, entry.Member, entry.Score)
	}
}

func writeJSON(path string, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}

	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}

	if err := os.WriteFile(path+".tmp", append(data, '\n'), 0o644); err != nil {
		return err
	}

	return os.Rename(path+".tmp", path)
}
