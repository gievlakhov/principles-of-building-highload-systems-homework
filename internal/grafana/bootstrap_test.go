package grafana

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

func TestBootstrapReusesAndRenewsToken(t *testing.T) {
	var accounts atomic.Int64
	var tokens atomic.Int64
	var revoked atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/user" {
			if r.Header.Get("Authorization") != "Bearer test-token" || revoked.Load() {
				w.WriteHeader(http.StatusUnauthorized)
			}

			return
		}

		user, password, ok := r.BasicAuth()
		if !ok || user != "admin" || password != "admin-secret" {
			w.WriteHeader(http.StatusUnauthorized)

			return
		}

		w.Header().Set("Content-Type", "application/json")

		switch r.Method + " " + r.URL.Path {
		case "GET /api/serviceaccounts/search":
			if accounts.Load() == 0 {
				json.NewEncoder(w).Encode(map[string]any{"serviceAccounts": []any{}})
			} else {
				json.NewEncoder(w).Encode(map[string]any{"serviceAccounts": []any{map[string]any{"id": 1, "name": "hw1-dashboard-generator"}}})
			}
		case "POST /api/serviceaccounts":
			accounts.Add(1)
			json.NewEncoder(w).Encode(map[string]any{"id": 1})
		case "GET /api/serviceaccounts/1/tokens":
			if tokens.Load() == 0 {
				json.NewEncoder(w).Encode([]any{})
			} else {
				json.NewEncoder(w).Encode([]any{map[string]any{"id": 1, "name": "hw1-dashboard-generator"}})
			}
		case "DELETE /api/serviceaccounts/1/tokens/1":
			w.WriteHeader(http.StatusOK)
		case "POST /api/serviceaccounts/1/tokens":
			tokens.Add(1)
			revoked.Store(false)
			json.NewEncoder(w).Encode(map[string]string{"key": "test-token"})
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	client, err := New(server.URL)
	if err != nil {
		t.Fatal(err)
	}

	client.Password = "admin-secret"
	path := filepath.Join(t.TempDir(), "token")

	for range 2 {
		if err := Bootstrap(t.Context(), client, path); err != nil {
			t.Fatal(err)
		}
	}

	if accounts.Load() != 1 || tokens.Load() != 1 {
		t.Fatalf("accounts = %d, tokens = %d", accounts.Load(), tokens.Load())
	}

	revoked.Store(true)
	if err := Bootstrap(t.Context(), client, path); err != nil {
		t.Fatal(err)
	}

	if accounts.Load() != 1 || tokens.Load() != 2 {
		t.Fatalf("renewal: accounts = %d, tokens = %d", accounts.Load(), tokens.Load())
	}

	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}

	if info.Mode().Perm() != 0o600 {
		t.Fatalf("token permissions = %o", info.Mode().Perm())
	}
}

func TestClientDoesNotExposeResponseSecrets(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		w.Write([]byte("sensitive-token"))
	}))
	defer server.Close()

	client, err := New(server.URL)
	if err != nil {
		t.Fatal(err)
	}

	err = client.Do(t.Context(), "GET", "/api/user", nil, nil)
	var status *StatusError

	if !errors.As(err, &status) || status.Code != 500 || strings.Contains(err.Error(), "sensitive-token") {
		t.Fatalf("unexpected error: %v", err)
	}
}
