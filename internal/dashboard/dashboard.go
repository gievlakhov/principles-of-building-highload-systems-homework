package dashboard

import (
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"hw1/pkg/httpmetrics"
)

const UID = "hw1-items"
const DatasourceUID = "victoriametrics"

type Dashboard struct {
	UID           string            `json:"uid"`
	Title         string            `json:"title"`
	SchemaVersion int               `json:"schemaVersion"`
	Editable      bool              `json:"editable"`
	Timezone      string            `json:"timezone"`
	Refresh       string            `json:"refresh"`
	Time          map[string]string `json:"time"`
	Tags          []string          `json:"tags"`
	Templating    map[string]any    `json:"templating"`
	Panels        []Panel           `json:"panels"`
}

type Panel struct {
	ID          int               `json:"id"`
	Title       string            `json:"title"`
	Type        string            `json:"type"`
	GridPos     Position          `json:"gridPos"`
	Datasource  map[string]string `json:"datasource,omitempty"`
	Targets     []Target          `json:"targets,omitempty"`
	FieldConfig map[string]any    `json:"fieldConfig,omitempty"`
	Options     map[string]any    `json:"options,omitempty"`
	Collapsed   bool              `json:"collapsed"`
	Panels      []Panel           `json:"panels,omitempty"`
}

type Position struct {
	X int `json:"x"`
	Y int `json:"y"`
	W int `json:"w"`
	H int `json:"h"`
}

type Target struct {
	RefID        string `json:"refId"`
	Expr         string `json:"expr"`
	LegendFormat string `json:"legendFormat"`
}

func Build(endpoints []httpmetrics.Endpoint) (Dashboard, error) {
	if err := Validate(endpoints); err != nil {
		return Dashboard{}, err
	}

	endpoints = slices.Clone(endpoints)
	slices.SortFunc(endpoints, func(a, b httpmetrics.Endpoint) int {
		return strings.Compare(a.ID, b.ID)
	})

	dashboard := Dashboard{
		UID: UID, Title: "Items / HTTP metrics", SchemaVersion: 41,
		Editable: false, Timezone: "browser", Refresh: "5s",
		Time: map[string]string{"from": "now-5m", "to": "now"},
		Tags: []string{"hw1", "generated"},
		Templating: map[string]any{"list": []any{
			variable("deployment", "Deployment", "label_values(http_server_requests_total, deployment)"),
			variable("datacenter", "Datacenter", `label_values(http_server_requests_total{deployment=~"${deployment:regex}"}, datacenter)`),
			variable("pod", "Pod", `label_values(http_server_requests_total{deployment=~"${deployment:regex}",datacenter=~"${datacenter:regex}"}, pod)`),
		}},
	}

	filters := `deployment=~"${deployment:regex}",datacenter=~"${datacenter:regex}",pod=~"${pod:regex}"`
	dashboard.Panels = append(dashboard.Panels,
		stat("Total RPS", "reqps", Position{X: 0, Y: 0, W: 8, H: 4}, rate(filters)),
		stat("Error ratio", "percentunit", Position{X: 8, Y: 0, W: 8, H: 4}, errorRatio(filters)),
		stat("p95 latency", "s", Position{X: 16, Y: 0, W: 8, H: 4}, quantile(filters, 0.95)),
	)

	for index, endpoint := range endpoints {
		y := 4 + index*9
		selector := filters + ",handler=" + strconv.Quote(endpoint.ID) + ",method=" + strconv.Quote(endpoint.Method)
		row := Panel{Title: endpoint.Method + " " + endpoint.Path, Type: "row", GridPos: Position{Y: y, W: 24, H: 1}}
		latency := series("Latency", "s", Position{X: 6, Y: y + 1, W: 6, H: 8})

		for i, percentile := range []int{50, 75, 90, 95, 99} {
			latency.Targets = append(latency.Targets, Target{
				RefID: string(rune('A' + i)), Expr: quantile(selector, float64(percentile)/100), LegendFormat: fmt.Sprintf("p%d", percentile),
			})
		}

		traffic := series("Traffic", "reqps", Position{X: 0, Y: y + 1, W: 6, H: 8})
		traffic.Targets = []Target{{RefID: "A", Expr: rate(selector), LegendFormat: "RPS"}}
		errors := series("Errors by HTTP code", "reqps", Position{X: 12, Y: y + 1, W: 6, H: 8})
		errors.Targets = []Target{{RefID: "A", Expr: `sum by (status_code) (rate(http_server_requests_total{` + selector + `,status_code=~"4..|5.."}[$__rate_interval]))`, LegendFormat: "{{status_code}}"}}
		ratio := series("Error ratio", "percentunit", Position{X: 18, Y: y + 1, W: 6, H: 8})
		ratio.Targets = []Target{{RefID: "A", Expr: errorRatio(selector), LegendFormat: "Errors / requests"}}
		dashboard.Panels = append(dashboard.Panels, row, traffic, latency, errors, ratio)
	}

	for i := range dashboard.Panels {
		dashboard.Panels[i].ID = i + 1
	}

	return dashboard, nil
}

func Validate(endpoints []httpmetrics.Endpoint) error {
	if len(endpoints) == 0 || len(endpoints) > 100 {
		return fmt.Errorf("expected 1 to 100 endpoints")
	}

	ids := make(map[string]bool)
	routes := make(map[string]bool)

	for _, endpoint := range endpoints {
		validMethod := false

		for _, method := range []string{http.MethodGet, http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodPatch, http.MethodHead, http.MethodOptions} {
			validMethod = validMethod || endpoint.Method == method
		}

		route := endpoint.Method + " " + endpoint.Path
		if endpoint.ID == "" || len(endpoint.ID) > 100 || strings.ContainsAny(endpoint.ID, "$\n\r") || !validMethod || !strings.HasPrefix(endpoint.Path, "/") || ids[endpoint.ID] || routes[route] {
			return fmt.Errorf("invalid or duplicate endpoint %q", endpoint.ID)
		}

		ids[endpoint.ID] = true
		routes[route] = true
	}

	return nil
}

func rate(selector string) string {
	return "sum(rate(http_server_requests_total{" + selector + "}[$__rate_interval]))"
}

func quantile(selector string, value float64) string {
	return fmt.Sprintf("histogram_quantile(%g, sum by (le) (rate(http_server_request_duration_seconds_bucket{%s}[$__rate_interval])))", value, selector)
}

func errorRatio(selector string) string {
	all := rate(selector)
	errors := rate(selector + `,status_code=~"4..|5.."`)

	return "(" + errors + " or (0 * " + all + ")) / clamp_min(" + all + ", 1e-9)"
}

func datasource() map[string]string {
	return map[string]string{"type": "prometheus", "uid": DatasourceUID}
}

func variable(name, label, query string) map[string]any {
	return map[string]any{
		"name": name, "label": label, "type": "query", "datasource": datasource(),
		"query": query, "definition": query, "refresh": 1, "sort": 1,
		"multi": true, "includeAll": true, "allValue": ".*",
		"current": map[string]any{"text": []string{"All"}, "value": []string{"$__all"}},
	}
}

func series(title, unit string, position Position) Panel {
	return Panel{
		Title: title, Type: "timeseries", GridPos: position, Datasource: datasource(),
		FieldConfig: map[string]any{
			"defaults":  map[string]any{"unit": unit, "min": 0, "color": map[string]string{"mode": "palette-classic"}},
			"overrides": []any{},
		},
		Options: map[string]any{
			"legend":  map[string]any{"displayMode": "list", "placement": "bottom"},
			"tooltip": map[string]any{"mode": "multi", "sort": "desc"},
		},
	}
}

func stat(title, unit string, position Position, expression string) Panel {
	panel := series(title, unit, position)
	panel.Type = "stat"
	panel.Targets = []Target{{RefID: "A", Expr: expression}}
	panel.Options = map[string]any{
		"reduceOptions": map[string]any{"calcs": []string{"lastNotNull"}, "fields": "", "values": false},
		"colorMode":     "value", "graphMode": "area", "textMode": "auto",
	}

	return panel
}
