package httpmetrics

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func TestResponseAccounting(t *testing.T) {
	for name, tt := range map[string]struct {
		handler http.HandlerFunc
		status  int
	}{
		"empty": {func(w http.ResponseWriter, r *http.Request) {}, 200},
		"implicit": {func(w http.ResponseWriter, r *http.Request) {
			w.Write([]byte("ok"))
		}, 200},
		"explicit": {func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(201)
		}, 201},
		"first status wins": {func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(404)
			w.WriteHeader(500)
		}, 404},
		"panic": {func(w http.ResponseWriter, r *http.Request) {
			panic("failure")
		}, 500},
		"panic after headers": {func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(202)
			panic("failure")
		}, 202},
		"flush": {func(w http.ResponseWriter, r *http.Request) {
			if err := http.NewResponseController(w).Flush(); err != nil {
				t.Fatal(err)
			}

			w.WriteHeader(500)
		}, 200},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				metrics := newMetrics(t)
				mux := http.NewServeMux()
				endpoint := Endpoint{ID: "get_item", Method: "GET", Path: "/items/{id}"}
				err := metrics.Register(mux, endpoint, func(w http.ResponseWriter, r *http.Request) {
					time.Sleep(25 * time.Millisecond)
					tt.handler(w, r)
				})
				if err != nil {
					t.Fatal(err)
				}

				response := httptest.NewRecorder()
				mux.ServeHTTP(response, httptest.NewRequest("GET", "/items/123", nil))
				if response.Code != tt.status {
					t.Fatalf("status = %d, want %d", response.Code, tt.status)
				}

				families, err := metrics.registry.Gather()
				if err != nil {
					t.Fatal(err)
				}

				if len(families) != 2 {
					t.Fatalf("metric families = %d", len(families))
				}

				for _, family := range families {
					if len(family.Metric) != 1 {
						t.Fatalf("%s: unexpected series count", family.GetName())
					}

					metric := family.Metric[0]
					labels := make(map[string]string)

					for _, label := range metric.Label {
						labels[label.GetName()] = label.GetValue()
					}

					if labels["handler"] != "get_item" || labels["method"] != "GET" || labels["deployment"] != "items" || labels["datacenter"] != "dc-1" || labels["pod"] != "1" {
						t.Fatalf("unexpected labels: %v", labels)
					}

					if metric.Counter != nil && (metric.Counter.GetValue() != 1 || labels["status_code"] != fmt.Sprint(tt.status)) {
						t.Fatalf("incorrect request counter: %v", metric)
					}

					if metric.Histogram != nil && (metric.Histogram.GetSampleCount() != 1 || metric.Histogram.GetSampleSum() != 0.025) {
						t.Fatalf("incorrect duration: %v", metric.Histogram)
					}
				}
			})
		})
	}
}

func TestDiscoveryAndConcurrentRequests(t *testing.T) {
	metrics := newMetrics(t)
	mux := http.NewServeMux()
	endpoint := Endpoint{ID: "get_item", Method: "GET", Path: "/items/{id}"}
	handler := func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}

	if err := metrics.Register(mux, endpoint, handler); err != nil {
		t.Fatal(err)
	}

	if err := metrics.Register(mux, endpoint, handler); err == nil {
		t.Fatal("duplicate endpoint accepted")
	}

	copy := metrics.Endpoints()
	copy[0].ID = "changed"
	discovery := httptest.NewRecorder()
	metrics.Discovery(discovery, httptest.NewRequest("GET", "/internal/endpoints", nil))
	var endpoints []Endpoint

	if err := json.Unmarshal(discovery.Body.Bytes(), &endpoints); err != nil {
		t.Fatal(err)
	}

	if len(endpoints) != 1 || endpoints[0] != endpoint {
		t.Fatalf("endpoints = %v", endpoints)
	}

	var workers sync.WaitGroup

	for id := range 100 {
		workers.Add(1)

		go func() {
			defer workers.Done()

			mux.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", fmt.Sprintf("/items/%d", id), nil))
		}()
	}

	workers.Wait()
	families, err := metrics.registry.Gather()
	if err != nil {
		t.Fatal(err)
	}

	for _, family := range families {
		if len(family.Metric) != 1 {
			t.Fatalf("unbounded series for %s", family.GetName())
		}

		metric := family.Metric[0]
		if metric.Counter != nil && metric.Counter.GetValue() != 100 {
			t.Fatalf("request count = %v", metric.Counter.GetValue())
		}

		if metric.Histogram != nil && metric.Histogram.GetSampleCount() != 100 {
			t.Fatalf("observation count = %d", metric.Histogram.GetSampleCount())
		}
	}
}

func newMetrics(t *testing.T) *Metrics {
	t.Helper()
	metrics, err := New(Identity{Deployment: "items", Datacenter: "dc-1", Pod: "1"})
	if err != nil {
		t.Fatal(err)
	}

	return metrics
}
