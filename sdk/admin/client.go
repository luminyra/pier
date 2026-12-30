// Package admin calls Pier's management listener from a trusted backend.
// Each call requires a raw Ward access token for the configured console app.
package admin

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// Client is safe to share across operators.
type Client struct {
	base string
	http *http.Client
}

// New accepts an HTTPS origin or loopback HTTP and disables redirects.
func New(origin string) (*Client, error) {
	return NewWithClient(origin, &http.Client{Timeout: 25 * time.Second})
}

// NewWithClient copies h without its cookie jar or redirect policy.
// Use a trusted transport that does not retry writes.
func NewWithClient(origin string, h *http.Client) (*Client, error) {
	u, err := url.Parse(origin)
	if h == nil || err != nil || u.Hostname() == "" || u.User != nil || strings.ContainsAny(origin, "?#") ||
		(u.EscapedPath() != "" && u.EscapedPath() != "/") ||
		(u.Scheme != "https" && !(u.Scheme == "http" && (u.Hostname() == "localhost" || net.ParseIP(u.Hostname()).IsLoopback()))) {
		return nil, errors.New("pier/admin: invalid origin or HTTP client")
	}
	client := *h
	client.Jar = nil
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	u.Path = "/v1/admin/"
	return &Client{base: u.String(), http: &client}, nil
}

// Error identifies an HTTP failure without retaining a potentially sensitive body.
type Error struct {
	Status    int
	RequestID string
}

func (e *Error) Error() string { return fmt.Sprintf("pier/admin: HTTP %d", e.Status) }

var (
	// ErrOperatorToken indicates a missing or malformed Ward JWT.
	ErrOperatorToken = errors.New("pier/admin: supply a raw Ward access token for the console app")
	// ErrInvalid indicates an invalid argument, detected before dispatch.
	ErrInvalid = errors.New("pier/admin: invalid command or query")
	// ErrResponse means the server did not provide the expected response.
	ErrResponse = errors.New("pier/admin: invalid response")

	credential = regexp.MustCompile(`^[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+$`)
)

// Status returns dependency failures as data, including Ready and NATSConnected.
func (c *Client) Status(ctx context.Context, token string) (Status, error) {
	s, err := call[Status](ctx, c, token, "status", nil)
	if err == nil && s.Node == "" {
		return Status{}, ErrResponse
	}
	return s, err
}

// Cluster returns the control plane snapshot. Releases[0] is the current policy.
func (c *Client) Cluster(ctx context.Context, token string) (Cluster, error) {
	s, err := call[Cluster](ctx, c, token, "cluster", nil)
	if err == nil && (len(s.Releases) == 0 || s.Releases[0].Revision == 0) {
		return Cluster{}, ErrResponse
	}
	return s, err
}

// Audit returns the latest operator events, newest first. Requires the operator
// role. AuditPage reads those before them.
func (c *Client) Audit(ctx context.Context, token string) ([]Event, error) {
	result, err := call[struct {
		Events []Event `json:"events"`
	}](ctx, c, token, "audit", nil)
	if err == nil && result.Events == nil {
		return nil, ErrResponse
	}
	return result.Events, err
}

// AuditPage returns up to limit operator events, newest first, at most 500 and
// 100 when it is zero, from before the position that a page's Next gave, or from
// the newest when that is zero. The last page has up to 64 more, from before
// Pier kept them in a stream. Requires the operator role.
func (c *Client) AuditPage(ctx context.Context, token string, before uint64, limit int) (AuditPage, error) {
	if limit < 0 || limit > 500 {
		return AuditPage{}, ErrInvalid
	}
	query := url.Values{"limit": {strconv.Itoa(cmp.Or(limit, 100))}}
	if before != 0 {
		query.Set("before", strconv.FormatUint(before, 10))
	}
	page, err := call[AuditPage](ctx, c, token, "audit?"+query.Encode(), nil)
	if err == nil && page.Events == nil {
		return AuditPage{}, ErrResponse
	}
	return page, err
}

// Devices reads a page from one node, starting at zero. Requires the operator role.
func (c *Client) Devices(ctx context.Context, token, node string, offset int) (Page, error) {
	if !validNode(node) || offset < 0 {
		return Page{}, ErrInvalid
	}
	query := url.Values{"node": {node}, "offset": {strconv.Itoa(offset)}}
	page, err := call[Page](ctx, c, token, "devices?"+query.Encode(), nil)
	if err == nil && (page.Devices == nil || page.Total < len(page.Devices)) {
		return Page{}, ErrResponse
	}
	return page, err
}

// Publish replaces the current policy if its revision still matches base.
func (c *Client) Publish(ctx context.Context, token string, base uint64, policy Policy) (uint64, error) {
	if base == 0 || policy.Services == nil || policy.Limits.MaxSessions < 1 || policy.Limits.Burst < 0 || policy.Limits.Rate < 0 {
		return 0, ErrInvalid
	}
	return c.release(ctx, token, "publish", struct {
		Base uint64 `json:"base"`
		Policy
	}{base, policy})
}

// Rollback publishes an older policy as a new revision if base is still current.
func (c *Client) Rollback(ctx context.Context, token string, base, revision uint64) (uint64, error) {
	if revision == 0 || revision >= base {
		return 0, ErrInvalid
	}
	return c.release(ctx, token, "rollback", struct {
		Base     uint64 `json:"base"`
		Revision uint64 `json:"revision"`
	}{base, revision})
}

func (c *Client) release(ctx context.Context, token, path string, body any) (uint64, error) {
	result, err := call[struct {
		Revision uint64 `json:"revision"`
	}](ctx, c, token, path, body)
	if err == nil && result.Revision == 0 {
		return 0, ErrResponse
	}
	return result.Revision, err
}

// Drain requests a drain (true) or resume (false). Check Node.AppliedDrain later.
func (c *Client) Drain(ctx context.Context, token, node string, draining bool) error {
	if !validNode(node) {
		return ErrInvalid
	}
	return c.command(ctx, token, "drain", struct {
		Node     string `json:"node"`
		Draining bool   `json:"draining"`
	}{node, draining})
}

// Kick disconnects the specific connection returned by Devices on this node.
func (c *Client) Kick(ctx context.Context, token, node string, device Device) error {
	if !validNode(node) || device.User == "" || device.Device == "" || device.Connection == "" {
		return ErrInvalid
	}
	return c.command(ctx, token, "kick", struct {
		Node       string `json:"node"`
		User       string `json:"user"`
		Device     string `json:"device"`
		Connection string `json:"connection"`
	}{node, device.User, device.Device, device.Connection})
}

func (c *Client) command(ctx context.Context, token, path string, body any) error {
	result, err := call[struct {
		OK bool `json:"ok"`
	}](ctx, c, token, path, body)
	if err == nil && !result.OK {
		return ErrResponse
	}
	return err
}

func validNode(node string) bool {
	return node != "" && !strings.ContainsFunc(node, func(r rune) bool {
		return r <= ' ' || r == '.' || r == '*' || r == '>' || r > 0x7e
	})
}

func call[T any](ctx context.Context, c *Client, token, path string, body any) (T, error) {
	var zero T
	if !credential.MatchString(token) {
		return zero, ErrOperatorToken
	}
	method := http.MethodGet
	var reader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return zero, err
		}
		method, reader = http.MethodPost, bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, reader)
	if err != nil {
		return zero, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
		req.GetBody = nil // Commands must not be replayed.
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return zero, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return zero, &Error{Status: resp.StatusCode, RequestID: resp.Header.Get("X-Request-ID")}
	}
	const limit = 16 << 20
	data, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return zero, err
	}
	var out *T
	if len(data) > limit || json.Unmarshal(data, &out) != nil || out == nil {
		return zero, ErrResponse
	}
	return *out, nil
}
