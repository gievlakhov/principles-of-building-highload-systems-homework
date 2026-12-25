package httpmetrics

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Identity struct {
	Deployment string
	Datacenter string
	Pod        string
}

type Endpoint struct {
	ID     string `json:"id"`
	Method string `json:"method"`
	Path   string `json:"path"`
}

type Metrics struct {
	registry  *prometheus.Registry
	requests  *prometheus.CounterVec
	duration  *prometheus.HistogramVec
	mu        sync.RWMutex
	endpoints []Endpoint
}

type responseWriter struct {
	http.ResponseWriter
	status int
}

func New(identity Identity) (*Metrics, error) {
	if identity.Deployment == "" || identity.Datacenter == "" || identity.Pod == "" {
		return nil, fmt.Errorf("deployment, datacenter and pod are required")
	}

	labels := prometheus.Labels{
		"deployment": identity.Deployment,
		"datacenter": identity.Datacenter,
		"pod":        identity.Pod,
	}

	m := &Metrics{
		registry: prometheus.NewRegistry(),
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name:        "http_server_requests_total",
			Help:        "Completed HTTP requests.",
			ConstLabels: labels,
		}, []string{"handler", "method", "status_code"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:        "http_server_request_duration_seconds",
			Help:        "HTTP handler duration in seconds.",
			ConstLabels: labels,
			Buckets:     []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5},
		}, []string{"handler", "method"}),
	}

	m.registry.MustRegister(m.requests, m.duration)

	return m, nil
}

func (m *Metrics) Register(mux *http.ServeMux, endpoint Endpoint, handler http.HandlerFunc) error {
	if endpoint.ID == "" || endpoint.Method == "" || endpoint.Path == "" || handler == nil {
		return fmt.Errorf("endpoint ID, method, path and handler are required")
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	for _, existing := range m.endpoints {
		if existing.ID == endpoint.ID || existing.Method == endpoint.Method && existing.Path == endpoint.Path {
			return fmt.Errorf("duplicate endpoint %q", endpoint.ID)
		}
	}

	mux.Handle(endpoint.Method+" "+endpoint.Path, m.wrap(endpoint, handler))
	m.endpoints = append(m.endpoints, endpoint)
	m.duration.WithLabelValues(endpoint.ID, endpoint.Method)

	return nil
}

func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

func (m *Metrics) Endpoints() []Endpoint {
	m.mu.RLock()
	defer m.mu.RUnlock()

	return slices.Clone(m.endpoints)
}

func (m *Metrics) Discovery(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(m.Endpoints())
}

func (m *Metrics) wrap(endpoint Endpoint, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		writer := &responseWriter{ResponseWriter: w}

		defer func() {
			failure := recover()
			if failure != nil && writer.status == 0 {
				http.Error(writer, "internal server error", http.StatusInternalServerError)
			}

			if writer.status == 0 {
				writer.status = http.StatusOK
			}

			m.requests.WithLabelValues(endpoint.ID, endpoint.Method, fmt.Sprint(writer.status)).Inc()
			m.duration.WithLabelValues(endpoint.ID, endpoint.Method).Observe(time.Since(start).Seconds())

			if failure != nil {
				slog.Error("handler panicked", "handler", endpoint.ID)

				if failure == http.ErrAbortHandler {
					panic(failure)
				}
			}
		}()

		next.ServeHTTP(writer, r)
	})
}

func (w *responseWriter) WriteHeader(status int) {
	if w.status != 0 {
		return
	}

	if status >= 200 || status == http.StatusSwitchingProtocols {
		w.status = status
	}

	w.ResponseWriter.WriteHeader(status)
}

func (w *responseWriter) Write(data []byte) (int, error) {
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}

	return w.ResponseWriter.Write(data)
}

func (w *responseWriter) FlushError() error {
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}

	return http.NewResponseController(w.ResponseWriter).Flush()
}

func (w *responseWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}
