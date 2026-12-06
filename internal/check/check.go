// Package check talks to fragment.com and t.me over plain HTTP (no Telegram login).
package check

import (
	"context"
	crand "crypto/rand"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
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

// NewRotatingClient sends every request from a fresh random source address inside an
// IPv6 prefix routed to this host (e.g. a VPS's /64), so per-IP rate limits apply per
// request instead of per server. The host needs: sysctl net.ipv6.ip_nonlocal_bind=1 and
// `ip -6 route replace local <prefix> dev lo` (deploy/setup.sh does both).
func NewRotatingClient(prefix string) (*Client, error) {
	_, ipnet, err := net.ParseCIDR(prefix)
	if err != nil || ipnet.IP.To4() != nil {
		return nil, fmt.Errorf("bad IPv6 prefix %q", prefix)
	}
	ones, _ := ipnet.Mask.Size()
	if ones > 112 {
		return nil, fmt.Errorf("IPv6 prefix %s too small to rotate", prefix)
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.DisableKeepAlives = true // one connection (and so one source IP) per request
	// Speak HTTP/1.1 only, and say so in TLS ALPN. (Cloning DefaultTransport keeps "h2" in
	// NextProtos; with a custom dialer the server then answers in HTTP/2 frames that the
	// HTTP/1 client can't parse.)
	tr.ForceAttemptHTTP2 = false
	tr.TLSClientConfig = &tls.Config{NextProtos: []string{"http/1.1"}}
	tr.TLSNextProto = map[string]func(string, *tls.Conn) http.RoundTripper{}
	tr.DialContext = func(ctx context.Context, _, addr string) (net.Conn, error) {
		d := net.Dialer{Timeout: 10 * time.Second, LocalAddr: &net.TCPAddr{IP: randomIn(ipnet)}}
		return d.DialContext(ctx, "tcp6", addr)
	}
	return &Client{
		HTTP:       &http.Client{Transport: tr, Timeout: 15 * time.Second},
		MaxRetries: 5,
	}, nil
}

func randomIn(n *net.IPNet) net.IP {
	ip := make(net.IP, net.IPv6len)
	crand.Read(ip)
	for i := range ip {
		ip[i] = n.IP[i]&n.Mask[i] | ip[i]&^n.Mask[i]
	}
	return ip
}

// NewClientFromEnv rotates over SWEEP_IPV6_PREFIX when set, else uses the default client.
func NewClientFromEnv() (*Client, error) {
	if p := os.Getenv("SWEEP_IPV6_PREFIX"); p != "" {
		return NewRotatingClient(p)
	}
	return NewClient(), nil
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

// Get fetches a page with the shared retry/backoff policy. Returns body and final URL.
func (c *Client) Get(ctx context.Context, url string) (string, string, error) {
	return c.get(ctx, url)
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
// An empty page is only trusted if a canary channel still shows its profile; otherwise
// t.me is throttling us and ErrRateLimited is returned.
func (c *Client) TmeOccupied(ctx context.Context, name string) (bool, error) {
	body, _, err := c.get(ctx, "https://t.me/"+name)
	if err != nil {
		return false, err
	}
	if !strings.Contains(body, "tgme_page") {
		// t.me serves its own page here (e.g. /login, /share): not a username at all.
		return false, ErrReservedRoute
	}
	if strings.Contains(body, "tgme_page_title") {
		return true, nil
	}
	if throttled, err := c.Throttled(ctx); err != nil {
		return false, err
	} else if throttled {
		return false, ErrRateLimited
	}
	return false, nil
}

// canaries are public channels that always exist and show a profile on t.me.
var canaries = []string{"telegram", "durov", "tginfo", "nytimes"}

// Throttled checks a canary channel. t.me doesn't answer 429 when it throttles an
// address range: it serves the "nobody has this name" page instead, for every name.
// So if a canary looks empty, every empty page from that moment is suspect.
func (c *Client) Throttled(ctx context.Context) (bool, error) {
	var b [1]byte
	crand.Read(b[:])
	body, _, err := c.get(ctx, "https://t.me/"+canaries[int(b[0])%len(canaries)])
	if err != nil {
		return false, err
	}
	return !strings.Contains(body, "tgme_page_title"), nil
}
