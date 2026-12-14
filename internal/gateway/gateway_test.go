package gateway

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/errs"
	"github.com/luminyra/moor"
	"github.com/luminyra/pier/internal/config"
	"github.com/luminyra/pier/internal/testclient"
	"github.com/luminyra/seal"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

const chat = 1 << 16 // service 1, method 0

func TestForward(t *testing.T) {
	h := newHarness(t, config.Limits{})
	c := h.user("ada")
	if c.Welcome.Session != "sid-ada" {
		t.Fatalf("session %q, want the sid claim", c.Welcome.Session)
	}
	f, err := c.Call(moor.KindRequest, chat|1, 7, []byte("hi"), nil)
	if err != nil {
		t.Fatal(err)
	}
	if f.Flags != 0 || string(f.Payload) != "echo:hi" || f.Command != chat|1 {
		t.Fatalf("response %+v", f)
	}
	req := <-h.seen
	want := map[string]string{
		HeaderUser: "ada", HeaderSession: "sid-ada", HeaderDevice: "dev-ada", HeaderPlatform: "ios",
		HeaderApp: app, HeaderCommand: fmt.Sprint(chat | 1), HeaderMethod: "1", HeaderNode: "node-1", HeaderTransport: "tcp",
	}
	for k, v := range want {
		if req.Headers[k] != v {
			t.Errorf("header %s = %q, want %q", k, req.Headers[k], v)
		}
	}
	if req.Headers[HeaderRequestID] == "" || req.Headers[HeaderRequestID] != req.ID {
		t.Errorf("request ID header %q, message ID %q", req.Headers[HeaderRequestID], req.ID)
	}
	if !strings.HasPrefix(req.Headers["traceparent"], "00-") {
		t.Errorf("traceparent %q", req.Headers["traceparent"])
	}
	if req.Topic != "chat" {
		t.Errorf("topic %q", req.Topic)
	}

	// A request without an ID gets no answer, but is forwarded in order.
	if err := c.Send(moor.Frame{Kind: moor.KindRequest, Command: chat | 1, Payload: []byte("quiet")}); err != nil {
		t.Fatal(err)
	}
	f, err = c.Call(moor.KindRequest, chat|1, 8, []byte("loud"), func(f moor.Frame) { t.Errorf("unexpected %+v", f) })
	if err != nil || string(f.Payload) != "echo:loud" {
		t.Fatalf("response %+v, %v", f, err)
	}
	if got := (<-h.seen).Payload; string(got) != "quiet" {
		t.Fatalf("first forwarded %q", got)
	}
	if hist, ok := h.metric("pier.request.duration").(metricdata.Histogram[float64]); !ok || len(hist.DataPoints) == 0 {
		t.Fatalf("no request metric: %+v", hist)
	}
}

func TestForwardErrors(t *testing.T) {
	h := newHarness(t, config.Limits{})
	c := h.user("bob")
	cases := []struct {
		command uint32
		payload []byte
		code    string
		message string
	}{
		{chat | 2, nil, "NOT_FOUND", "No such chat."},
		{chat | 3, nil, CodeInternal, ""},
		{chat | 4, nil, CodeTimeout, ""},
		{chat | 5, nil, CodeTooLarge, ""},
		{chat | 1, make([]byte, 5000), CodeTooLarge, ""},
		{2<<16 | 1, nil, CodeUnavailable, ""},
		{9<<16 | 1, nil, CodeUnknownService, ""},
		{0x0000_00ff, nil, CodeUnknownCommand, ""},
	}
	for i, tc := range cases {
		f, err := c.Call(moor.KindRequest, tc.command, uint32(i+1), tc.payload, nil)
		if err != nil {
			t.Fatal(err)
		}
		code, message := errorOf(t, f)
		if code != tc.code || message != tc.message {
			t.Errorf("command %#x: %s %q, want %s %q", tc.command, code, message, tc.code, tc.message)
		}
	}
}

func TestSetBackground(t *testing.T) {
	h := newHarness(t, config.Limits{})
	c := h.user("cy")
	f, err := c.Call(moor.KindRequest, CommandSetBackground, 1, []byte{1}, nil)
	if err != nil || f.Flags != 0 || len(f.Payload) != 0 {
		t.Fatalf("response %+v, %v", f, err)
	}
	routes, _ := h.locator.Lookup(context.Background(), UserKey(app, "cy"))
	if len(routes) != 1 || !routes[0].Background {
		t.Fatalf("routes %+v", routes)
	}
	for _, p := range [][]byte{nil, {2}, {0, 0}} {
		f, err := c.Call(moor.KindRequest, CommandSetBackground, 2, p, nil)
		if err != nil {
			t.Fatal(err)
		}
		if code, _ := errorOf(t, f); code != CodeBadRequest {
			t.Fatalf("payload %v: %s", p, code)
		}
	}
	// Without an ID nothing is answered.
	if err := c.Send(moor.Frame{Kind: moor.KindRequest, Command: CommandSetBackground, Payload: []byte{0}}); err != nil {
		t.Fatal(err)
	}
	if f, err := c.Call(moor.KindRequest, chat|1, 3, nil, func(f moor.Frame) { t.Errorf("unexpected %+v", f) }); err != nil || f.Flags != 0 {
		t.Fatalf("%+v %v", f, err)
	}
	routes, _ = h.locator.Lookup(context.Background(), UserKey(app, "cy"))
	if routes[0].Background {
		t.Fatal("still in the background")
	}

	// A failing locator still sets the flag on the node.
	h.locator.fail.Store(true)
	if f, err := c.Call(moor.KindRequest, CommandSetBackground, 4, []byte{1}, nil); err != nil || f.Flags != 0 {
		t.Fatalf("%+v %v", f, err)
	}
}

// TestSharedPool signs one user of a shared pool in to two apps: each app
// sees only its own connections.
func TestSharedPool(t *testing.T) {
	h := newHarness(t, config.Limits{})
	k := h.keys
	if UserKey(app, "ada") != "app-1:ada" {
		t.Fatalf("key %q", UserKey(app, "ada"))
	}
	// The same device in both apps: neither replaces the other.
	mine := h.connect(k.token("ada", app, time.Hour, device("sid-1", "dev-ada", "ios")))
	theirs := h.connect(k.token("ada", other, time.Hour, device("sid-2", "dev-ada", "ios")))
	for name, c := range map[string]*testclient.Client{app: mine, other: theirs} {
		if _, err := c.Call(moor.KindRequest, chat|1, 1, nil, nil); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		req := <-h.seen
		if req.Headers[HeaderUser] != "ada" || req.Headers[HeaderApp] != name {
			t.Fatalf("%s: headers %v", name, req.Headers)
		}
		routes, err := h.locator.Lookup(context.Background(), UserKey(name, "ada"))
		if err != nil || len(routes) != 1 {
			t.Fatalf("%s: routes %+v, %v", name, routes, err)
		}
	}
	if routes, _ := h.locator.Lookup(context.Background(), "ada"); len(routes) != 0 {
		t.Fatalf("routes under the plain user: %+v", routes)
	}

	// A push to one app's user reaches only that app's devices.
	push := moor.Frame{Kind: moor.KindPush, Command: chat | 9, Payload: []byte("yours")}
	if err := h.node.Router().Deliver(context.Background(), push, moor.Target{User: UserKey(app, "ada")}); err != nil {
		t.Fatal(err)
	}
	if f, err := mine.Next(moor.KindPush); err != nil || string(f.Payload) != "yours" {
		t.Fatalf("push %+v, %v", f, err)
	}
	// A frame queued for theirs would come before this response.
	if _, err := theirs.Call(moor.KindRequest, chat|1, 2, nil, func(f moor.Frame) { t.Errorf("other app got %+v", f) }); err != nil {
		t.Fatal(err)
	}
}

func TestRateLimit(t *testing.T) {
	h := newHarness(t, config.Limits{Rate: 0.001, Burst: 2, MaxSessions: 10})
	c := h.user("dee")
	var codes []string
	for i := range 4 {
		f, err := c.Call(moor.KindRequest, chat|1, uint32(i+1), nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		code := "OK"
		if f.Flags&moor.FlagError != 0 {
			code, _ = errorOf(t, f)
		}
		codes = append(codes, code)
	}
	if strings.Join(codes, ",") != "OK,OK,PIER_RATE_LIMITED,PIER_RATE_LIMITED" {
		t.Fatalf("codes %v", codes)
	}
	// Another session has its own bucket; the same limits keep the bucket.
	before := h.gw.table.Load().limiter
	if err := h.gw.Apply(&config.Config{Services: []config.Service{{ID: 1, Name: "chat"}}, Limits: config.Limits{Rate: 0.001, Burst: 2, MaxSessions: 10}}); err != nil {
		t.Fatal(err)
	}
	if h.gw.table.Load().limiter != before {
		t.Fatal("unchanged limits made a new limiter")
	}
	if f, err := h.user("eve").Call(moor.KindRequest, chat|1, 1, nil, nil); err != nil || f.Flags != 0 {
		t.Fatalf("%+v %v", f, err)
	}
	if err := h.gw.Apply(&config.Config{Limits: config.Limits{Rate: -1, MaxSessions: 1}}); err != nil {
		t.Fatal(err) // a negative rate is off; Validate refuses it before
	}
	if err := h.gw.Apply(&config.Config{Limits: config.Limits{Rate: 1, MaxSessions: 0}}); err == nil {
		t.Fatal("invalid limits applied")
	}
	if limitKey(moor.Identity{User: "u", Device: "d"}) != "u/d" {
		t.Fatal("limit key without a session")
	}
}

func TestAuth(t *testing.T) {
	h := newHarness(t, config.Limits{})
	k := h.keys
	addr := h.node.TCPAddr().String()
	refused := func(token string) {
		t.Helper()
		c, err := testclient.TCP(addr)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		if reason, _ := testclient.ClosedReason(c.Auth(token)); reason != moor.ReasonUnauthorized {
			t.Fatalf("token %.20q: reason %s", token, reason)
		}
	}
	refused("not-a-token")
	refused(k.token("u", app, time.Hour, nil))                      // no session or device
	refused(k.token("u", app, time.Hour, map[string]any{"sid": 5})) // malformed
	refused(k.expired("u", device("s", "d", "")))
	c, err := testclient.TCP(addr) // an empty Auth frame
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.Send(moor.Frame{Kind: moor.KindAuth, ID: 1}); err != nil {
		t.Fatal(err)
	}
	if reason, _ := testclient.ClosedReason(c.Auth("")); reason != moor.ReasonUnauthorized {
		t.Fatalf("empty token: %s", reason)
	}

	// A browser session without a device is keyed by its session.
	web := h.connect(k.token("u", app, time.Hour, device("sid-web", "", "")))
	if web.Welcome.Session != "sid-web" {
		t.Fatalf("session %q", web.Welcome.Session)
	}
	if _, err := web.Call(moor.KindRequest, chat|1, 1, nil, nil); err != nil {
		t.Fatal(err)
	}
	if req := <-h.seen; req.Headers[HeaderDevice] != "sid-web" || req.Headers[HeaderPlatform] != "" {
		t.Fatalf("headers %v", req.Headers)
	}

	a := &Auth{Verifier: k.verifier(), Audience: []string{"elsewhere"}}
	if _, err := a.Authenticate(context.Background(), moor.Handshake{Credentials: []byte(k.token("u", app, time.Hour, device("s", "", "")))}); !errors.Is(err, errNoAudience) {
		t.Fatalf("other audience: %v", err)
	}
}

func TestRefresh(t *testing.T) {
	h := newHarness(t, config.Limits{})
	k := h.keys
	claims := device("sid-fay", "dev-fay", "android")
	c := h.connect(k.token("fay", app, time.Minute, claims))
	f, err := c.Call(moor.KindRefresh, 0, 9, []byte(k.token("fay", app, 2*time.Hour, claims)), nil)
	if err != nil {
		t.Fatal(err)
	}
	expires, err := moor.ParseExpiry(f.Payload)
	if err != nil || f.Flags != 0 || time.Until(expires) < time.Hour {
		t.Fatalf("refresh %+v: %v, %v", f, expires, err)
	}
	for token, want := range map[string]string{
		"garbage":                                CodeUnauthorized,
		k.token("fay", other, time.Hour, claims): "MOOR_IDENTITY_CHANGED",
		k.token("fay", app, time.Hour, device("sid-x", "dev-fay", "android")): "MOOR_IDENTITY_CHANGED",
	} {
		f, err := c.Call(moor.KindRefresh, 0, 10, []byte(token), nil)
		if err != nil {
			t.Fatal(err)
		}
		if code, _ := errorOf(t, f); code != want {
			t.Errorf("refresh: %s, want %s", code, want)
		}
	}
	if sum, ok := h.metric("pier.connection.events").(metricdata.Sum[int64]); !ok || len(sum.DataPoints) == 0 {
		t.Fatalf("no refresh-failed events: %+v", sum)
	}
}

func TestWebSocketCredentials(t *testing.T) {
	h := newHarness(t, config.Limits{})
	token := h.keys.token("gus", app, time.Hour, device("sid-gus", "dev-gus", "web"))
	base := "ws://" + h.node.WSAddr().String() + "/"

	c, _, err := testclient.WS(t.Context(), base, http.Header{"Authorization": {"Bearer " + token}})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Auth(""); err != nil {
		t.Fatal(err)
	}
	c.Close()

	c, _, err = testclient.WS(t.Context(), base+"?access_token="+url.QueryEscape(token), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Auth(""); err != nil {
		t.Fatal(err)
	}
	if f, err := c.Call(moor.KindRequest, chat|1, 1, []byte("w"), nil); err != nil || string(f.Payload) != "echo:w" {
		t.Fatalf("%+v %v", f, err)
	}
	if req := <-h.seen; req.Headers[HeaderTransport] != "ws" {
		t.Fatalf("transport %q", req.Headers[HeaderTransport])
	}
	c.Close()

	c, _, err = testclient.WS(t.Context(), base, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Auth(token); err != nil {
		t.Fatal(err)
	}
	c.Close()

	_, resp, err := testclient.WS(t.Context(), base, http.Header{"Authorization": {"Bearer nope"}})
	if err == nil || resp == nil || resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("bad token upgrade: %v %v", resp, err)
	}
}

func TestErrorPayload(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want string
	}{
		{errors.New("plain"), `{"code":"INTERNAL"}`},
		{errs.New("x", errs.Code.Attr("A"), errs.Public.Attr("Shown")), `{"code":"A","message":"Shown"}`},
		{forwardError(dove.ErrNoResponders), `{"code":"PIER_UNAVAILABLE"}`},
		{forwardError(context.DeadlineExceeded), `{"code":"PIER_TIMEOUT"}`},
		{forwardError(context.Canceled), `{"code":"PIER_UNAVAILABLE"}`},
		{forwardError(dove.ErrTooLarge), `{"code":"PIER_TOO_LARGE"}`},
		{authError(fmt.Errorf("%w: down", seal.ErrKeysUnavailable)), `{"code":"PIER_UNAVAILABLE"}`},
		{authError(seal.ErrUnauthenticated), `{"code":"PIER_UNAUTHORIZED"}`},
		{moor.ErrIdentityChanged, `{"code":"MOOR_IDENTITY_CHANGED"}`},
	} {
		if got := string(ErrorPayload(tc.err)); got != tc.want {
			t.Errorf("%v: %s, want %s", tc.err, got, tc.want)
		}
	}
	if Service(0x0003_0004) != 3 || Method(0x0003_0004) != 4 {
		t.Fatal("command split")
	}
}

func TestDefaults(t *testing.T) {
	g := New(Options{})
	if g.o.Logger == nil || g.o.Metrics == nil {
		t.Fatal("defaults not set")
	}
	w := NewWebhooks(&kicks{}, nil, nil, nil, nil)
	if w.logger == nil || w.client == nil || w.metrics == nil {
		t.Fatal("webhook defaults not set")
	}
	for p, want := range map[string]string{"": "unknown", "ios": "ios", "toaster": "other"} {
		if got := platformLabel(p); got != want {
			t.Errorf("platform %q: %q", p, got)
		}
	}
	m := NewMetrics(nil, nil, nil)
	for _, e := range []moor.Event{
		{Kind: moor.Connected, Transport: "tcp", Identity: moor.Identity{User: "u"}},
		{Kind: moor.Disconnected, Transport: "tcp", Reason: moor.ReasonIdle},
		{Kind: moor.Refused, Reason: moor.ReasonUnauthorized, Err: errors.New("bad")},
		{Kind: moor.Overflow, Identity: moor.Identity{User: "u", Session: "s"}},
		{Kind: moor.Dropped, Count: 3},
	} {
		m.Observe(e)
	}
}
