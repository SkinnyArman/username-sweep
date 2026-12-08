// Package gcs is a minimal Google Cloud Storage client for VMs: it authenticates with the
// VM's service account through the metadata server, so no SDK or key file is needed.
package gcs

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sync"
	"time"
)

var ErrNotFound = errors.New("gcs: object not found")

type Client struct {
	Bucket string
	http   *http.Client

	mu      sync.Mutex
	token   string
	expires time.Time
}

func New(bucket string) *Client {
	return &Client{Bucket: bucket, http: &http.Client{Timeout: 60 * time.Second}}
}

func (c *Client) auth(ctx context.Context) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.token != "" && time.Until(c.expires) > time.Minute {
		return c.token, nil
	}
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet,
		"http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token", nil)
	req.Header.Set("Metadata-Flavor", "Google")
	resp, err := c.http.Do(req)
	if err != nil {
		return "", fmt.Errorf("gcs: metadata token (not on a GCP VM?): %w", err)
	}
	defer resp.Body.Close()
	var t struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int    `json:"expires_in"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&t); err != nil || t.AccessToken == "" {
		return "", fmt.Errorf("gcs: bad metadata token response (%d)", resp.StatusCode)
	}
	c.token, c.expires = t.AccessToken, time.Now().Add(time.Duration(t.ExpiresIn)*time.Second)
	return c.token, nil
}

func (c *Client) do(ctx context.Context, method, u string, body []byte) ([]byte, error) {
	tok, err := c.auth(ctx)
	if err != nil {
		return nil, err
	}
	req, _ := http.NewRequestWithContext(ctx, method, u, bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+tok)
	if body != nil {
		req.Header.Set("Content-Type", "application/octet-stream")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if resp.StatusCode == http.StatusNotFound {
		return nil, ErrNotFound
	}
	if resp.StatusCode/100 != 2 {
		return nil, fmt.Errorf("gcs: %s %s: http %d: %.200s", method, u, resp.StatusCode, b)
	}
	return b, err
}

// Put uploads data as bucket/object (overwriting).
func (c *Client) Put(ctx context.Context, object string, data []byte) error {
	u := "https://storage.googleapis.com/upload/storage/v1/b/" + url.PathEscape(c.Bucket) +
		"/o?uploadType=media&name=" + url.QueryEscape(object)
	_, err := c.do(ctx, http.MethodPost, u, data)
	return err
}

// Get downloads bucket/object. Returns ErrNotFound if it doesn't exist.
func (c *Client) Get(ctx context.Context, object string) ([]byte, error) {
	u := "https://storage.googleapis.com/storage/v1/b/" + url.PathEscape(c.Bucket) +
		"/o/" + url.PathEscape(object) + "?alt=media"
	return c.do(ctx, http.MethodGet, u, nil)
}

// List returns the names of objects that start with prefix (up to 1000; enough for a
// handoff queue that's drained every few seconds).
func (c *Client) List(ctx context.Context, prefix string) ([]string, error) {
	u := "https://storage.googleapis.com/storage/v1/b/" + url.PathEscape(c.Bucket) +
		"/o?fields=items(name)&prefix=" + url.QueryEscape(prefix)
	b, err := c.do(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	var r struct {
		Items []struct {
			Name string `json:"name"`
		} `json:"items"`
	}
	if err := json.Unmarshal(b, &r); err != nil {
		return nil, fmt.Errorf("gcs: list %s: %w", prefix, err)
	}
	names := make([]string, len(r.Items))
	for i, it := range r.Items {
		names[i] = it.Name
	}
	return names, nil
}

// Delete removes bucket/object. A missing object is not an error.
func (c *Client) Delete(ctx context.Context, object string) error {
	u := "https://storage.googleapis.com/storage/v1/b/" + url.PathEscape(c.Bucket) + "/o/" + url.PathEscape(object)
	_, err := c.do(ctx, http.MethodDelete, u, nil)
	if err == ErrNotFound {
		return nil
	}
	return err
}
