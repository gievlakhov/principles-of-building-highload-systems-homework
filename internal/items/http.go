package items

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"time"

	"hw1/pkg/httpmetrics"
)

func Register(mux *http.ServeMux, metrics *httpmetrics.Metrics, store *Store, demo bool) error {
	routes := []struct {
		endpoint httpmetrics.Endpoint
		handler  http.HandlerFunc
	}{
		{httpmetrics.Endpoint{ID: "create_item", Method: "POST", Path: "/items"}, store.create},
		{httpmetrics.Endpoint{ID: "get_item", Method: "GET", Path: "/items/{id}"}, store.get},
		{httpmetrics.Endpoint{ID: "update_item", Method: "PUT", Path: "/items/{id}"}, store.update},
	}

	for _, route := range routes {
		handler := route.handler
		if demo {
			handler = simulate(handler)
		}

		if err := metrics.Register(mux, route.endpoint, handler); err != nil {
			return err
		}
	}

	return nil
}

func (s *Store) create(w http.ResponseWriter, r *http.Request) {
	name, err := readName(w, r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)

		return
	}

	item := s.Create(name)
	w.Header().Set("Location", fmt.Sprintf("/items/%d", item.ID))
	writeJSON(w, http.StatusCreated, item)
}

func (s *Store) get(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		http.Error(w, "invalid item ID", http.StatusBadRequest)

		return
	}

	item, ok := s.Get(id)
	if !ok {
		http.Error(w, "item not found", http.StatusNotFound)

		return
	}

	writeJSON(w, http.StatusOK, item)
}

func (s *Store) update(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		http.Error(w, "invalid item ID", http.StatusBadRequest)

		return
	}

	name, err := readName(w, r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)

		return
	}

	item, ok := s.Update(id, name)
	if !ok {
		http.Error(w, "item not found", http.StatusNotFound)

		return
	}

	writeJSON(w, http.StatusOK, item)
}

func readName(w http.ResponseWriter, r *http.Request) (string, error) {
	r.Body = http.MaxBytesReader(w, r.Body, 4096)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	var input struct {
		Name string `json:"name"`
	}

	if err := decoder.Decode(&input); err != nil {
		return "", errors.New("invalid JSON")
	}

	if err := decoder.Decode(new(any)); err != io.EOF {
		return "", errors.New("expected one JSON object")
	}

	name := strings.TrimSpace(input.Name)
	if name == "" || len(name) > 200 {
		return "", errors.New("name must contain 1 to 200 bytes")
	}

	return name, nil
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(value)
}

func simulate(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		delay := time.Duration(5+rand.IntN(45)) * time.Millisecond
		if rand.IntN(10) == 0 {
			delay += 150 * time.Millisecond
		}

		timer := time.NewTimer(delay)
		defer timer.Stop()

		select {
		case <-r.Context().Done():
			w.WriteHeader(http.StatusRequestTimeout)

			return
		case <-timer.C:
		}

		if r.Header.Get("X-Demo-Failure") == "true" {
			http.Error(w, "demo service unavailable", http.StatusServiceUnavailable)

			return
		}

		next(w, r)
	}
}
