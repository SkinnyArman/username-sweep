// Package check talks to fragment.com and t.me over plain HTTP (no Telegram login).
package check

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"time"
)

const userAgent = "Mozilla/5.0 (Macintosh; Intel Mac OS X 14_0) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0 Safari/537.36"

// ErrRateLimited is returned when the remote keeps answering 429 after retries.
var ErrRateLimited = errors.New("rate limited")

// ErrReservedRoute means t.me/<name> is one of t.me's own pages, so the name can't be a username.
var ErrReservedRoute = errors.New("reserved t.me route")

type Client struct {
	HTTP       *http.Client
	MaxRetries int
}

func NewClient() *Client {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConnsPerHost = 32
	tr.ForceAttemptHTTP2 = true
	return &Client{
		HTTP:       &http.Client{Transport: tr, Timeout: 15 * time.Second},
		MaxRetries: 5,
	}
}

// get fetches url, retrying 429/5xx/network errors with exponential backoff.
// It returns the body and the final URL after redirects.
func (c *Client) get(ctx context.Context, url string) (string, string, error) {
	backoff := 2 * time.Second
	var lastErr error
	for attempt := 0; attempt <= c.MaxRetries; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return "", "", ctx.Err()
			case <-time.After(backoff):
			}
			backoff *= 2
		}
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		req.Header.Set("User-Agent", userAgent)
		req.Header.Set("Accept-Language", "en-US,en;q=0.9")
		resp, err := c.HTTP.Do(req)
		if err != nil {
			lastErr = err
			continue
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
		resp.Body.Close()
		switch {
		case resp.StatusCode == http.StatusTooManyRequests:
			lastErr = ErrRateLimited
			continue
		case resp.StatusCode >= 500:
			lastErr = fmt.Errorf("http %d", resp.StatusCode)
			continue
		case resp.StatusCode != http.StatusOK:
			return "", "", fmt.Errorf("http %d", resp.StatusCode)
		case err != nil:
			lastErr = err
			continue
		}
		return string(body), resp.Request.URL.String(), nil
	}
	return "", "", lastErr
}

// FragmentStatus is what fragment.com says about a username.
type FragmentStatus struct {
	OnFragment bool   // false: Fragment redirected to search (never auctioned / not an NFT)
	Status     string // lowercased header status, e.g. "taken", "sold", "on auction", "for sale", "available"
}

// Collectible reports whether the name exists as a Fragment NFT (or is reserved there),
// which means it can never be claimed for free through the Telegram API.
func (s FragmentStatus) Collectible() bool {
	return s.OnFragment && s.Status != "taken"
}

var fragHeaderStatus = regexp.MustCompile(`tm-section-header-status[^"]*">([^<]+)<`)

func (c *Client) Fragment(ctx context.Context, name string) (FragmentStatus, error) {
	body, final, err := c.get(ctx, "https://fragment.com/username/"+name)
	if err != nil {
		return FragmentStatus{}, err
	}
	if !strings.Contains(final, "/username/") {
		return FragmentStatus{OnFragment: false}, nil
	}
	m := fragHeaderStatus.FindStringSubmatch(body)
	if m == nil {
		return FragmentStatus{}, fmt.Errorf("fragment: no status found for %s", name)
	}
	return FragmentStatus{OnFragment: true, Status: strings.ToLower(strings.TrimSpace(m[1]))}, nil
}

// TmeOccupied reports whether t.me/<name> shows a real user/channel/bot profile.
// A free name renders a generic "Telegram: Contact @name" page with no profile title.
func (c *Client) TmeOccupied(ctx context.Context, name string) (bool, error) {
	body, _, err := c.get(ctx, "https://t.me/"+name)
	if err != nil {
		return false, err
	}
	if !strings.Contains(body, "tgme_page") {
		// t.me serves its own page here (e.g. /login, /share): not a username at all.
		return false, ErrReservedRoute
	}
	return strings.Contains(body, "tgme_page_title"), nil
}
