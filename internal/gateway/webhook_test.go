package gateway

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/luminyra/hail"
	"github.com/luminyra/moor"
	"github.com/luminyra/pier/internal/config"
)

type hook struct {
	t      *testing.T
	secret hail.Secret
	server *httptest.Server
	kicks  *kicks
	w      *Webhooks
}

func newHook(t *testing.T, forward string) *hook {
	t.Helper()
	old, secret := hail.NewSecret(), hail.NewSecret()
	h := &hook{t: t, secret: secret, kicks: &kicks{}}
	h.w = NewWebhooks(h.kicks, []string{app, other}, nil, quiet, nil)
	h.w.Apply(config.Webhook{Secrets: []string{old.Encode(), secret.Encode()}, ForwardURL: forward, ForwardTimeout: time.Second})
	h.server = httptest.NewServer(h.w)
	t.Cleanup(h.server.Close)
	return h
}

func (h *hook) post(body string, sign bool) *http.Response {
	h.t.Helper()
	req, err := http.NewRequest(http.MethodPost, h.server.URL, strings.NewReader(body))
	if err != nil {
		h.t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	if sign {
		hail.SetHeaders(req.Header, "msg_1", time.Now(), []byte(body), h.secret)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		h.t.Fatal(err)
	}
	resp.Body.Close()
	return resp
}

func TestWebhookKicks(t *testing.T) {
	h := newHook(t, "")
	for body, status := range map[string]int{
		`{"type":"session.ended","data":{"appId":"app-1","userId":"u1","sessionId":"s1","reason":"logout"}}`: 204,
		`{"type":"user.deleted","data":{"appId":"app-1","user":{"userId":"u2"}}}`:                            204,
		`{"type":"user.deleted","data":{"appId":"app-2","user":{"userId":"u2"}}}`:                            204,
		`{"type":"user.updated","data":{"appId":"app-1","user":{"userId":"u3","disabled":true}}}`:            204,
		`{"type":"user.updated","data":{"appId":"app-1","user":{"userId":"u4","disabled":false}}}`:           204,
		`{"type":"session.ended","data":{"appId":"app-9","userId":"u5","sessionId":"s5"}}`:                   204,
		`{"type":"user.created","data":{"appId":"app-1","user":{"userId":"u6"}}}`:                            204,
		`{"type":"`: 400,
	} {
		if resp := h.post(body, true); resp.StatusCode != status {
			t.Errorf("%s: %d, want %d", body, resp.StatusCode, status)
		}
	}
	got := map[string]kick{}
	for _, k := range h.kicks.all() {
		got[k.target.User] = k
	}
	// Each app's event closes only that app's connections of the user.
	want := map[string]kick{
		"app-1:u1": {ReasonSessionEnded, "session ended: logout", moor.Target{User: "app-1:u1", Session: "s1"}},
		"app-1:u2": {ReasonUserDeleted, "user deleted", moor.Target{User: "app-1:u2"}},
		"app-2:u2": {ReasonUserDeleted, "user deleted", moor.Target{User: "app-2:u2"}},
		"app-1:u3": {ReasonUserDisabled, "user disabled", moor.Target{User: "app-1:u3"}},
	}
	if len(got) != len(want) {
		t.Fatalf("kicks %+v", got)
	}
	for user, k := range want {
		g := got[user]
		if g.reason != k.reason || g.text != k.text || g.target.User != k.target.User || g.target.Session != k.target.Session {
			t.Errorf("%s: %+v, want %+v", user, g, k)
		}
		if g.reason.Reconnect() {
			t.Errorf("%s: reason %d asks to reconnect", user, g.reason)
		}
	}

	if resp := h.post(`{}`, false); resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unsigned: %d", resp.StatusCode)
	}
	resp, err := http.Get(h.server.URL)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("GET: %d", resp.StatusCode)
	}
	big := `{"type":"x","pad":"` + strings.Repeat("a", int(hail.DefaultMaxBody)) + `"}`
	if resp := h.post(big, true); resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("large: %d", resp.StatusCode)
	}

	h.kicks.err = errors.New("locator down")
	if resp := h.post(`{"type":"user.deleted","data":{"appId":"app-1","user":{"userId":"u2"}}}`, true); resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("failed kick: %d", resp.StatusCode)
	}
}

func TestWebhookForward(t *testing.T) {
	var mu sync.Mutex
	var got []*http.Request
	var bodies []string
	status := http.StatusAccepted
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		got, bodies = append(got, r), append(bodies, string(b))
		s := status
		mu.Unlock()
		w.Header().Set("Retry-After", "7")
		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(s)
		_, _ = io.WriteString(w, "noted")
	}))
	defer backend.Close()
	h := newHook(t, backend.URL+"/hooks")

	body := `{"type":"user.created","data":{"appId":"app-1","user":{"userId":"u1"}}}`
	resp := h.post(body, true)
	if resp.StatusCode != http.StatusAccepted || resp.Header.Get("Retry-After") != "7" {
		t.Fatalf("forwarded: %d %v", resp.StatusCode, resp.Header)
	}
	mu.Lock()
	r := got[0]
	if bodies[0] != body || r.URL.Path != "/hooks" || r.Header.Get("Webhook-Id") != "msg_1" || r.Header.Get("Webhook-Signature") == "" || r.Header.Get("Content-Type") != "application/json" {
		t.Errorf("backend got %s %v %q", r.URL, r.Header, bodies[0])
	}
	status = http.StatusInternalServerError
	mu.Unlock()
	if err := hail.Verify(r.Header, []byte(bodies[0]), h.secret); err != nil {
		t.Errorf("forwarded signature: %v", err)
	}
	if resp := h.post(body, true); resp.StatusCode != http.StatusBadGateway || resp.Header.Get("Retry-After") != "7" {
		t.Fatalf("backend failure: %d %v", resp.StatusCode, resp.Header)
	}
	backend.Close()
	if resp := h.post(body, true); resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("backend down: %d", resp.StatusCode)
	}
	h.w.Apply(config.Webhook{Secrets: []string{h.secret.Encode()}, ForwardURL: "http://bad host/"})
	if resp := h.post(body, true); resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("bad URL: %d", resp.StatusCode)
	}
}
