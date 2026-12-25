package loadgen

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type Config struct {
	Targets   []string
	StartRPS  float64
	TargetRPS float64
	Ramp      time.Duration
	Duration  time.Duration
	Workers   int
	ErrorRate float64
}

type Stats struct {
	Requests  atomic.Int64
	Errors    atomic.Int64
	Transport atomic.Int64
	Dropped   atomic.Int64
}

func (c Config) Validate() error {
	if len(c.Targets) == 0 || c.Workers < 1 || c.Workers > 1000 || c.StartRPS <= 0 || c.TargetRPS < c.StartRPS || c.TargetRPS > 10000 || c.Ramp < 0 || c.Duration < 0 || c.ErrorRate < 0 || c.ErrorRate > 1 {
		return fmt.Errorf("invalid load configuration")
	}

	for _, value := range []float64{c.StartRPS, c.TargetRPS, c.ErrorRate} {
		if math.IsNaN(value) || math.IsInf(value, 0) {
			return fmt.Errorf("load parameters must be finite")
		}
	}

	for _, target := range c.Targets {
		parsed, err := url.Parse(target)
		if err != nil || parsed.Host == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" || parsed.Scheme != "http" && parsed.Scheme != "https" {
			return fmt.Errorf("invalid target URL")
		}
	}

	return nil
}

func (c Config) Rate(elapsed time.Duration) float64 {
	if c.Ramp == 0 || elapsed >= c.Ramp {
		return c.TargetRPS
	}

	return c.StartRPS + (c.TargetRPS-c.StartRPS)*float64(elapsed)/float64(c.Ramp)
}

func Run(ctx context.Context, config Config, stats *Stats) error {
	if err := config.Validate(); err != nil {
		return err
	}

	if config.Duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, config.Duration)
		defer cancel()
	}

	transport := &http.Transport{
		MaxIdleConns: config.Workers * len(config.Targets), MaxIdleConnsPerHost: config.Workers,
		MaxConnsPerHost: config.Workers, IdleConnTimeout: 30 * time.Second,
		ResponseHeaderTimeout: 5 * time.Second,
	}

	defer transport.CloseIdleConnections()

	client := &http.Client{Timeout: 5 * time.Second, Transport: transport}
	jobs := make(chan struct{})
	var workers sync.WaitGroup

	for range config.Workers {
		workers.Add(1)

		go func() {
			defer workers.Done()

			ids := make([]int64, len(config.Targets))

			for range jobs {
				request(ctx, client, config, ids, stats)
			}
		}()
	}

	defer workers.Wait()
	defer close(jobs)

	start := time.Now()
	lastReport := start
	var previous int64
	timer := time.NewTimer(0)
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case now := <-timer.C:
			select {
			case jobs <- struct{}{}:
			default:
				stats.Dropped.Add(1)
			}

			if now.Sub(lastReport) >= 10*time.Second {
				completed := stats.Requests.Load()
				slog.Info("load", "rps", float64(completed-previous)/now.Sub(lastReport).Seconds(), "requests", completed, "errors", stats.Errors.Load(), "transport_errors", stats.Transport.Load(), "dropped", stats.Dropped.Load())
				previous = completed
				lastReport = now
			}

			timer.Reset(time.Duration(float64(time.Second) / config.Rate(time.Since(start))))
		}
	}
}

func request(ctx context.Context, client *http.Client, config Config, ids []int64, stats *Stats) {
	target := rand.IntN(len(config.Targets))
	method := http.MethodGet
	choice := rand.IntN(10)
	if choice < 2 || ids[target] == 0 {
		method = http.MethodPost
	} else if choice < 5 {
		method = http.MethodPut
	}

	id := strconv.FormatInt(ids[target], 10)
	body := `{"name":"load item"}`
	failure := false
	if rand.Float64() < config.ErrorRate {
		switch rand.IntN(3) {
		case 0:
			failure = true
		case 1:
			id = "invalid"
			body = `{"name":`
		case 2:
			id = "9223372036854775807"
			body = `{"name":""}`
		}
	}

	path := strings.TrimRight(config.Targets[target], "/") + "/items"
	if method != http.MethodPost {
		path += "/" + id
	}

	req, err := http.NewRequestWithContext(ctx, method, path, strings.NewReader(body))
	if err != nil {
		stats.Transport.Add(1)

		return
	}

	req.Header.Set("Content-Type", "application/json")
	if failure {
		req.Header.Set("X-Demo-Failure", "true")
	}

	response, err := client.Do(req)
	if err != nil {
		stats.Transport.Add(1)

		return
	}

	defer response.Body.Close()

	stats.Requests.Add(1)
	if response.StatusCode >= 400 {
		stats.Errors.Add(1)
	}

	if method == http.MethodPost && response.StatusCode == http.StatusCreated {
		var item struct {
			ID int64 `json:"id"`
		}

		if err := json.NewDecoder(io.LimitReader(response.Body, 4096)).Decode(&item); err != nil {
			stats.Transport.Add(1)

			return
		}

		ids[target] = item.ID
	} else {
		if _, err := io.Copy(io.Discard, io.LimitReader(response.Body, 4096)); err != nil {
			stats.Transport.Add(1)
		}

		if response.StatusCode == http.StatusNotFound && id == strconv.FormatInt(ids[target], 10) {
			ids[target] = 0
		}
	}
}
