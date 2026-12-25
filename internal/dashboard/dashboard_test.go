package dashboard

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"hw1/internal/grafana"
	"hw1/pkg/httpmetrics"
)

func TestGenerateUsesRuntimeEndpoints(t *testing.T) {
	endpoints := []httpmetrics.Endpoint{{ID: "custom_report", Method: "GET", Path: "/reports/{name}"}}
	app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/internal/endpoints" {
			t.Errorf("unexpected discovery path: %s", r.URL.Path)
		}

		json.NewEncoder(w).Encode(endpoints)
	}))
	defer app.Close()

	var updates atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-token" {
			t.Error("missing service account token")
		}

		if r.URL.Path == "/api/datasources/uid/victoriametrics/health" {
			json.NewEncoder(w).Encode(map[string]string{"status": "OK"})

			return
		}

		if r.Method != "POST" || r.URL.Path != "/api/dashboards/db" {
			t.Errorf("unexpected Grafana request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)

			return
		}

		var input struct {
			Dashboard Dashboard `json:"dashboard"`
			Overwrite bool      `json:"overwrite"`
		}

		if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)

			return
		}

		if input.Dashboard.Editable || input.Dashboard.UID != UID || !input.Overwrite {
			t.Error("dashboard must be non-editable and updated by stable UID")
		}

		if len(input.Dashboard.Panels) != 8 || input.Dashboard.Panels[3].Title != "GET /reports/{name}" {
			t.Error("panels do not match runtime endpoints")
		}

		latency := input.Dashboard.Panels[5]
		if len(latency.Targets) != 5 {
			t.Error("missing latency quantiles")
		}

		for _, target := range latency.Targets {
			if !strings.Contains(target.Expr, "sum by (le) (rate(") || !strings.Contains(target.Expr, `handler="custom_report"`) {
				t.Errorf("invalid percentile aggregation: %s", target.Expr)
			}
		}

		updates.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	client, err := grafana.New(server.URL)
	if err != nil {
		t.Fatal(err)
	}

	client.Token = "test-token"

	for range 2 {
		if err := Generate(t.Context(), client, app.URL); err != nil {
			t.Fatal(err)
		}
	}

	if updates.Load() != 2 {
		t.Fatalf("dashboard updates = %d", updates.Load())
	}
}

func TestRejectInvalidDiscovery(t *testing.T) {
	valid := httpmetrics.Endpoint{ID: "get", Method: "GET", Path: "/items"}

	for name, endpoints := range map[string][]httpmetrics.Endpoint{
		"empty":       nil,
		"duplicate":   {valid, valid},
		"missing ID":  {{Method: "GET", Path: "/items"}},
		"bad method":  {{ID: "get", Method: "INVALID", Path: "/items"}},
		"bad path":    {{ID: "get", Method: "GET", Path: "items"}},
		"template ID": {{ID: "${pod}", Method: "GET", Path: "/items"}},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := Build(endpoints); err == nil {
				t.Fatal("invalid discovery accepted")
			}
		})
	}
}
