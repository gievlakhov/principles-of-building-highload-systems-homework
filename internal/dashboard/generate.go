package dashboard

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"hw1/internal/grafana"
	"hw1/pkg/httpmetrics"
)

func Discover(ctx context.Context, client *http.Client, address string) ([]httpmetrics.Endpoint, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(address, "/")+"/internal/endpoints", nil)
	if err != nil {
		return nil, err
	}

	response, err := client.Do(req)
	if err != nil {
		return nil, err
	}

	defer response.Body.Close()

	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("endpoint discovery: HTTP %d", response.StatusCode)
	}

	var endpoints []httpmetrics.Endpoint

	if err := json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(&endpoints); err != nil {
		return nil, err
	}

	return endpoints, Validate(endpoints)
}

func Generate(ctx context.Context, client *grafana.Client, application string) error {
	endpoints, err := Discover(ctx, &http.Client{Timeout: 10 * time.Second}, application)
	if err != nil {
		return err
	}

	dashboard, err := Build(endpoints)
	if err != nil {
		return err
	}

	if err := waitDatasource(ctx, client); err != nil {
		return err
	}

	return client.Do(ctx, http.MethodPost, "/api/dashboards/db", map[string]any{
		"dashboard": dashboard, "overwrite": true, "message": "Generated from application endpoints",
	}, nil)
}

func waitDatasource(ctx context.Context, client *grafana.Client) error {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for {
		var health struct {
			Status string `json:"status"`
		}

		err := client.Do(ctx, http.MethodGet, "/api/datasources/uid/"+DatasourceUID+"/health", nil, &health)
		if err == nil && health.Status == "OK" {
			return nil
		}

		select {
		case <-ctx.Done():
			return fmt.Errorf("datasource not ready: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}
