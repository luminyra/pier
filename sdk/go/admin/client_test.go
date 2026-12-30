package admin_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/luminyra/pier/sdk/go/admin"
)

const (
	viewer   = "header.viewer.signature"
	operator = "header.operator.signature"
)

func TestControlPlane(t *testing.T) {
	checkBody := func(r *http.Request, want string) {
		t.Helper()
		var got, expected any
		if r.Header.Get("Content-Type") != "application/json" || json.NewDecoder(r.Body).Decode(&got) != nil ||
			json.Unmarshal([]byte(want), &expected) != nil || !reflect.DeepEqual(got, expected) {
			t.Errorf("%s body = %v, want %s", r.URL, got, want)
		}
	}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Request-ID", "req-1")
		path := r.Method + " " + r.URL.Path
		write := r.Header.Get("Authorization") == "Bearer "+operator
		if !write && (r.Header.Get("Authorization") != "Bearer "+viewer ||
			(path != "GET /v1/admin/status" && path != "GET /v1/admin/cluster")) {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		switch path {
		case "GET /v1/admin/status":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"node": "control", "live": true, "ready": true, "control": true, "can_write": write,
				"nats_connected": true, "identity_signing": true, "admission": map[string]int{"waiting": 3},
			})
		case "GET /v1/admin/cluster":
			io.WriteString(w, `{"nodes":[{"node":"a+b","draining":true,"applied_drain":false}],"releases":[{"revision":7,"services":[{"id":7,"name":"chat","subject":"messages","timeout_ms":1000}],"limits":{"rate":10.5,"burst":21,"max_sessions":100}}]}`)
		case "GET /v1/admin/audit":
			if q := r.URL.RawQuery; q != "" && q != "limit=100" && q != "before=7&limit=20" {
				t.Errorf("query: %v", q)
			}
			io.WriteString(w, `{"events":[{"at":"2026-12-01T10:00:00Z","action":"kick","actor":"ada","result":"unknown"}],"next":7}`)
		case "GET /v1/admin/devices":
			if q := r.URL.Query(); q.Get("node") != "a+b" || q.Get("offset") != "10" {
				t.Errorf("query: %v", q)
			}
			io.WriteString(w, `{"total":11,"devices":[{"user":"u","device":"d","platform":"ios","transport":"ws","connection":"public"}]}`)
		case "POST /v1/admin/publish":
			checkBody(r, `{"base":7,"services":[{"id":7,"name":"chat","subject":"messages","timeout_ms":1000}],"limits":{"rate":10.5,"burst":21,"max_sessions":100}}`)
			io.WriteString(w, `{"revision":8}`)
		case "POST /v1/admin/rollback":
			checkBody(r, `{"base":8,"revision":7}`)
			io.WriteString(w, `{"revision":9}`)
		case "POST /v1/admin/drain":
			checkBody(r, `{"node":"a+b","draining":false}`)
			io.WriteString(w, `{"ok":true}`)
		case "POST /v1/admin/kick":
			checkBody(r, `{"node":"a+b","user":"u","device":"d","connection":"public"}`)
			io.WriteString(w, `{"ok":true}`)
		default:
			t.Errorf("unexpected route %s", path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	c, err := admin.NewWithClient(server.URL+"/", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	for _, token := range []string{viewer, operator} {
		s, err := c.Status(ctx, token)
		if err != nil || !s.Control || s.CanWrite != (token == operator) || !s.IdentitySigning || !s.NATSConnected || s.Admission.Waiting != 3 {
			t.Fatalf("status: %+v, %v", s, err)
		}
	}
	cluster, err := c.Cluster(ctx, viewer)
	if err != nil || len(cluster.Nodes) != 1 || !cluster.Nodes[0].Draining || cluster.Nodes[0].AppliedDrain {
		t.Fatalf("cluster: %+v, %v", cluster, err)
	}
	node, release := cluster.Nodes[0].Node, cluster.Releases[0]
	_, err = c.Audit(ctx, viewer)
	requireStatus(t, err, http.StatusForbidden)
	requireStatus(t, c.Drain(ctx, viewer, node, true), http.StatusForbidden)
	events, err := c.Audit(ctx, operator)
	if err != nil || len(events) != 1 || events[0].At.IsZero() || events[0].Result != "unknown" {
		t.Fatalf("audit: %+v, %v", events, err)
	}
	history, err := c.AuditPage(ctx, operator, 0, 0)
	if err != nil || len(history.Events) != 1 || history.Next != 7 {
		t.Fatalf("audit page: %+v, %v", history, err)
	}
	if _, err := c.AuditPage(ctx, operator, history.Next, 20); err != nil {
		t.Fatal(err)
	}
	if _, err := c.AuditPage(ctx, operator, 0, 501); !errors.Is(err, admin.ErrInvalid) {
		t.Fatalf("a page too large: %v", err)
	}
	page, err := c.Devices(ctx, operator, node, 10)
	if err != nil || page.Total != 11 || len(page.Devices) != 1 {
		t.Fatalf("devices: %+v, %v", page, err)
	}
	revision, err := c.Publish(ctx, operator, release.Revision, release.Policy)
	if err != nil || revision != 8 {
		t.Fatalf("publish: %d, %v", revision, err)
	}
	if rev, err := c.Rollback(ctx, operator, revision, release.Revision); err != nil || rev != 9 {
		t.Fatalf("rollback: %d, %v", rev, err)
	}
	if err := c.Drain(ctx, operator, node, false); err != nil {
		t.Fatal(err)
	}
	if err := c.Kick(ctx, operator, node, page.Devices[0]); err != nil {
		t.Fatal(err)
	}
}

func requireStatus(t *testing.T, err error, status int) {
	t.Helper()
	var problem *admin.Error
	if !errors.As(err, &problem) || problem.Status != status || problem.RequestID != "req-1" || strings.Contains(err.Error(), operator) {
		t.Fatalf("expected HTTP %d with request ID, got %v", status, err)
	}
}

func TestNodeStatusAndBadResponses(t *testing.T) {
	for _, body := range []string{`{"node":"n","live":true,"ready":false,"nats_connected":false}`, "null", "{}", "{", "{}{}"} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != "GET" || r.URL.Path != "/v1/admin/status" || r.Header.Get("Authorization") != "Bearer "+viewer {
				t.Errorf("unexpected status request: %s %s", r.Method, r.URL)
			}
			io.WriteString(w, body)
		}))
		c, err := admin.New(server.URL)
		if err != nil {
			t.Fatal(err)
		}
		s, err := c.Status(t.Context(), viewer)
		server.Close()
		if strings.HasPrefix(body, `{"node"`) {
			if err != nil || !s.Live || s.Ready || s.Control || s.NATSConnected {
				t.Fatalf("degraded node: %+v, %v", s, err)
			}
		} else if !errors.Is(err, admin.ErrResponse) {
			t.Fatalf("response %q: %v", body, err)
		}
	}
}

func TestNoReplay(t *testing.T) {
	for _, status := range []int{301, 307, 308, 401, 409, 503} {
		var calls atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			w.Header().Set("X-Request-ID", "req-1")
			w.Header().Set("Location", "/elsewhere")
			http.Error(w, operator, status)
		}))
		h := server.Client()
		c, err := admin.NewWithClient(server.URL, h)
		if err != nil || h.CheckRedirect != nil {
			t.Fatalf("client policy: %v", err)
		}
		requireStatus(t, c.Drain(t.Context(), operator, "n", true), status)
		_, err = c.Status(t.Context(), viewer)
		requireStatus(t, err, status)
		server.Close()
		if calls.Load() != 2 {
			t.Fatalf("retried a request after HTTP %d", status)
		}
	}
}

func TestInvalidRequests(t *testing.T) {
	for _, origin := range []string{"", "http://pier.example", "https://user@pier.example", "https://pier.example/%2F", "https://pier.example/admin", "https://pier.example?", "https://pier.example#", "ftp://localhost"} {
		if _, err := admin.New(origin); err == nil {
			t.Fatalf("accepted origin %q", origin)
		}
	}
	if _, err := admin.NewWithClient("https://pier.example", nil); err == nil {
		t.Fatal("accepted nil HTTP client")
	}
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("dispatched invalid request")
	}))
	defer server.Close()
	c, err := admin.New(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	for _, token := range []string{"", "ward_sk_app", "Bearer a.b.c", "a..c", "a.b.c\n"} {
		if _, err := c.Status(ctx, token); !errors.Is(err, admin.ErrOperatorToken) {
			t.Fatalf("expected token error, got %v", err)
		}
	}
	_, offset := c.Devices(ctx, operator, "node", -1)
	_, node := c.Devices(ctx, operator, "bad.node", 0)
	_, base := c.Publish(ctx, operator, 0, admin.Policy{})
	_, revision := c.Rollback(ctx, operator, 5, 5)
	for _, err := range []error{offset, node, base, revision, c.Drain(ctx, operator, "*", true), c.Kick(ctx, operator, "node", admin.Device{})} {
		if !errors.Is(err, admin.ErrInvalid) {
			t.Fatalf("expected argument error, got %v", err)
		}
	}
	ctx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := c.Status(ctx, viewer); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled context: %v", err)
	}
}
