package items

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"hw1/pkg/httpmetrics"
)

func TestItemLifecycle(t *testing.T) {
	mux := itemMux(t)
	created := call(mux, "POST", "/items", `{"name":"first"}`)
	if created.Code != 201 || created.Header().Get("Location") != "/items/1" {
		t.Fatalf("create: %d %s", created.Code, created.Body.String())
	}

	for _, tt := range []struct {
		method string
		body   string
		name   string
	}{
		{"GET", "", "first"},
		{"PUT", `{"name":"second"}`, "second"},
		{"GET", "", "second"},
	} {
		response := call(mux, tt.method, "/items/1", tt.body)
		var item Item

		if err := json.Unmarshal(response.Body.Bytes(), &item); err != nil {
			t.Fatal(err)
		}

		if response.Code != 200 || item.ID != 1 || item.Name != tt.name {
			t.Fatalf("%s: %d %+v", tt.method, response.Code, item)
		}
	}
}

func TestInvalidRequests(t *testing.T) {
	mux := itemMux(t)

	for _, tt := range []struct {
		method string
		path   string
		body   string
		status int
	}{
		{"POST", "/items", `{`, 400},
		{"POST", "/items", `{"name":" "}`, 400},
		{"POST", "/items", `{"name":"ok","unknown":1}`, 400},
		{"POST", "/items", `{"name":"ok"}{}`, 400},
		{"POST", "/items", `{"name":"` + strings.Repeat("a", 5000) + `"}`, 400},
		{"GET", "/items/not-a-number", "", 400},
		{"GET", "/items/0", "", 400},
		{"GET", "/items/999", "", 404},
		{"PUT", "/items/999", `{"name":"ok"}`, 404},
		{"DELETE", "/items/1", "", 405},
	} {
		response := call(mux, tt.method, tt.path, tt.body)
		if response.Code != tt.status {
			t.Errorf("%s %s: status = %d, want %d", tt.method, tt.path, response.Code, tt.status)
		}
	}
}

func TestStoreConcurrencyAndCapacity(t *testing.T) {
	store := NewStore(1000)
	var workers sync.WaitGroup

	for index := range 100 {
		workers.Add(1)

		go func() {
			defer workers.Done()

			item := store.Create(fmt.Sprint(index))
			if _, ok := store.Update(item.ID, "updated"); !ok {
				t.Error("created item missing during update")
			}

			if value, ok := store.Get(item.ID); !ok || value.Name != "updated" {
				t.Error("updated item missing during read")
			}
		}()
	}

	workers.Wait()
	if len(store.items) != 100 {
		t.Fatalf("stored %d items", len(store.items))
	}

	bounded := NewStore(2)
	first := bounded.Create("first")
	second := bounded.Create("second")
	third := bounded.Create("third")
	if _, ok := bounded.Get(first.ID); ok {
		t.Fatal("oldest item was not evicted")
	}

	for _, item := range []Item{second, third} {
		if actual, ok := bounded.Get(item.ID); !ok || actual != item {
			t.Fatalf("recent item missing: %+v", item)
		}
	}
}

func itemMux(t *testing.T) *http.ServeMux {
	t.Helper()
	metrics, err := httpmetrics.New(httpmetrics.Identity{Deployment: "test", Datacenter: "test", Pod: "1"})
	if err != nil {
		t.Fatal(err)
	}

	mux := http.NewServeMux()
	if err := Register(mux, metrics, NewStore(100), false); err != nil {
		t.Fatal(err)
	}

	return mux
}

func call(handler http.Handler, method, path, body string) *httptest.ResponseRecorder {
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(method, path, strings.NewReader(body)))

	return response
}
