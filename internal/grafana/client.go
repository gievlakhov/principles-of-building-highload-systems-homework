package grafana

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

type Client struct {
	URL      string
	Token    string
	Password string
	HTTP     *http.Client
}

type StatusError struct {
	Method string
	Path   string
	Code   int
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("Grafana %s %s: HTTP %d", e.Method, e.Path, e.Code)
}

func New(address string) (*Client, error) {
	parsed, err := url.Parse(address)
	if err != nil || parsed.Host == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" || parsed.Scheme != "http" && parsed.Scheme != "https" {
		return nil, fmt.Errorf("invalid Grafana URL")
	}

	return &Client{
		URL: strings.TrimRight(address, "/"),
		HTTP: &http.Client{
			Timeout: 15 * time.Second,
			CheckRedirect: func(req *http.Request, via []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}, nil
}

func (c *Client) Do(ctx context.Context, method, path string, input, output any) error {
	var body bytes.Buffer

	if input != nil {
		if err := json.NewEncoder(&body).Encode(input); err != nil {
			return err
		}
	}

	req, err := http.NewRequestWithContext(ctx, method, c.URL+path, &body)
	if err != nil {
		return err
	}

	req.Header.Set("Content-Type", "application/json")
	if c.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.Token)
	} else {
		req.SetBasicAuth("admin", c.Password)
	}

	response, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}

	defer response.Body.Close()

	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return &StatusError{Method: method, Path: path, Code: response.StatusCode}
	}

	if output == nil {
		_, err := io.Copy(io.Discard, io.LimitReader(response.Body, 4<<20))

		return err
	}

	return json.NewDecoder(io.LimitReader(response.Body, 4<<20)).Decode(output)
}
