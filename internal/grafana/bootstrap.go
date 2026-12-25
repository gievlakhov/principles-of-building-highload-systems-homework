package grafana

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
)

func Bootstrap(ctx context.Context, client *Client, tokenPath string) error {
	stored, err := os.ReadFile(tokenPath)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}

	if len(stored) > 0 {
		probe := *client
		probe.Token = strings.TrimSpace(string(stored))
		err := probe.Do(ctx, http.MethodGet, "/api/user", nil, nil)
		if err == nil {
			return nil
		}

		var status *StatusError
		if !errors.As(err, &status) || status.Code != http.StatusUnauthorized {
			return err
		}
	}

	const name = "hw1-dashboard-generator"
	var search struct {
		Accounts []struct {
			ID   int64  `json:"id"`
			Name string `json:"name"`
		} `json:"serviceAccounts"`
	}

	if err := client.Do(ctx, http.MethodGet, "/api/serviceaccounts/search?query="+url.QueryEscape(name), nil, &search); err != nil {
		return err
	}

	var accountID int64

	for _, account := range search.Accounts {
		if account.Name == name {
			accountID = account.ID
			break
		}
	}

	if accountID == 0 {
		var account struct {
			ID int64 `json:"id"`
		}

		if err := client.Do(ctx, http.MethodPost, "/api/serviceaccounts", map[string]any{"name": name, "role": "Editor", "isDisabled": false}, &account); err != nil {
			return err
		}

		accountID = account.ID
	}

	path := fmt.Sprintf("/api/serviceaccounts/%d/tokens", accountID)
	var tokens []struct {
		ID   int64  `json:"id"`
		Name string `json:"name"`
	}

	if err := client.Do(ctx, http.MethodGet, path, nil, &tokens); err != nil {
		return err
	}

	for _, token := range tokens {
		if token.Name == name {
			if err := client.Do(ctx, http.MethodDelete, fmt.Sprintf("%s/%d", path, token.ID), nil, nil); err != nil {
				return err
			}
		}
	}

	var token struct {
		Key string `json:"key"`
	}

	if err := client.Do(ctx, http.MethodPost, path, map[string]any{"name": name, "secondsToLive": 0}, &token); err != nil {
		return err
	}

	if token.Key == "" {
		return fmt.Errorf("Grafana returned an empty service account token")
	}

	return WriteSecret(tokenPath, token.Key)
}

func WriteSecret(path, value string) error {
	if err := os.WriteFile(path+".tmp", []byte(value), 0o600); err != nil {
		return err
	}

	return os.Rename(path+".tmp", path)
}
