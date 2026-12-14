package app_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/luminyra/dove"
	dovenats "github.com/luminyra/dove/nats"
	"github.com/luminyra/errs"
	"github.com/luminyra/hail"
	"github.com/luminyra/moor"
	moornats "github.com/luminyra/moor/nats"
	"github.com/luminyra/pier/internal/app"
	"github.com/luminyra/pier/internal/gateway"
	"github.com/luminyra/pier/internal/testclient"
	"github.com/luminyra/seal"
	"github.com/nats-io/nats-server/v2/server"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	issuer = "https://ward.test"
	appID  = "app-1"
	// otherApp shares ward's pool of users with appID.
	otherApp = "app-2"
	chat     = 1 << 16
)

type logBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// startNATS runs a NATS server with JetStream for the test.
func startNATS(t testing.TB) string {
	t.Helper()
	s, err := server.NewServer(&server.Options{
		Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), NoLog: true, NoSigs: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	go s.Start()
	if !s.ReadyForConnections(10 * time.Second) {
		t.Fatal("NATS did not start")
	}
	t.Cleanup(func() { s.Shutdown(); s.WaitForShutdown() })
	return s.ClientURL()
}

// ward is the token issuer: it signs tokens and serves their JWKS.
type ward struct {
	t      testing.TB
	signer *seal.Signer
	url    string
}

func startWard(t testing.TB) *ward {
	t.Helper()
	key, err := seal.GenerateKey("EdDSA")
	if err != nil {
		t.Fatal(err)
	}
	ring, err := seal.NewKeyRing(key)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := seal.NewSigner(seal.SignerConfig{Issuer: issuer, Keys: ring, Type: "at+jwt"})
	if err != nil {
		t.Fatal(err)
	}
	jwks := httptest.NewServer(ring.Handler(time.Minute))
	t.Cleanup(jwks.Close)
	return &ward{t: t, signer: signer, url: jwks.URL + "/.well-known/jwks.json"}
}

func (w *ward) token(user, sid, device, platform string, ttl time.Duration) string {
	w.t.Helper()
	return w.tokenFor(appID, user, sid, device, platform, ttl)
}

func (w *ward) tokenFor(aud, user, sid, device, platform string, ttl time.Duration) string {
	w.t.Helper()
	extra := map[string]any{"sid": sid, "platform": platform}
	if device != "" {
		extra["device_id"] = device
	}
	tok, err := w.signer.Sign(context.Background(), seal.Token{Subject: user, Audience: []string{aud}, TTL: ttl, Extra: extra})
	if err != nil {
		w.t.Fatal(err)
	}
	return tok
}

// backend is a chat service: it answers requests over NATS and pushes to
// clients through a moor.Router, as an app's backend does.
type backend struct {
	t       testing.TB
	conn    *natsgo.Conn
	router  *moor.Router
	locator *moornats.Locator
	seen    chan dove.Message
}

func startBackend(t testing.TB, natsURL string) *backend {
	t.Helper()
	conn, err := natsgo.Connect(natsURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Close)
	b := &backend{t: t, conn: conn, seen: make(chan dove.Message, 16)}
	exchange, err := dovenats.NewExchange(dovenats.ExchangeConfig{Conn: conn, Prefix: "im.rpc"})
	if err != nil {
		t.Fatal(err)
	}
	calls, err := exchange.Answer("chat", "chat")
	if err != nil {
		t.Fatal(err)
	}
	responder := dove.NewResponder(calls, b.answer, dove.ResponderConfig{Concurrency: 8})
	if err := responder.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { responder.Close() })
	js, err := jetstream.New(conn)
	if err != nil {
		t.Fatal(err)
	}
	if b.locator, err = moornats.NewLocator(t.Context(), moornats.Config{JetStream: js}); err != nil {
		t.Fatal(err)
	}
	direct, err := dovenats.NewDirect(dovenats.DirectConfig{Conn: conn, Prefix: "im.push"})
	if err != nil {
		t.Fatal(err)
	}
	b.router = &moor.Router{Locator: b.locator, Publisher: direct}
	return b
}

func (b *backend) answer(_ context.Context, req dove.Message) (dove.Message, error) {
	b.seen <- req
	if req.Headers[gateway.HeaderMethod] == "2" {
		return dove.Message{}, errs.New("no such chat", errs.Code.Attr("NOT_FOUND"), errs.Public.Attr("No such chat."))
	}
	return dove.Message{Payload: append([]byte("ack:"), req.Payload...)}, nil
}

// pier runs the application with the configuration until the test ends.
type pier struct {
	path  string
	addrs map[string]net.Addr
	log   *logBuffer
	stop  func() error
}

func startPier(t testing.TB, config string) *pier {
	t.Helper()
	path := filepath.Join(t.TempDir(), "pier.yaml")
	if err := os.WriteFile(path, []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	p := &pier{path: path, log: &logBuffer{}}
	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan map[string]net.Addr, 1)
	done := make(chan error, 1)
	go func() {
		done <- app.Run(ctx, []string{"-config", path}, app.Options{
			Version: "test", Log: p.log,
			Lookup:  func(string) (string, bool) { return "", false },
			Started: func(a map[string]net.Addr) { started <- a },
		})
	}()
	select {
	case p.addrs = <-started:
	case err := <-done:
		cancel()
		t.Fatalf("pier did not start: %v\n%s", err, p.log)
	case <-time.After(20 * time.Second):
		cancel()
		t.Fatalf("pier did not start in time\n%s", p.log)
	}
	var once sync.Once
	var result error
	p.stop = func() error {
		once.Do(func() {
			cancel()
			select {
			case result = <-done:
			case <-time.After(30 * time.Second):
				result = fmt.Errorf("pier did not stop")
			}
		})
		return result
	}
	t.Cleanup(func() {
		if err := p.stop(); err != nil {
			t.Errorf("stop: %v", err)
		}
		if t.Failed() {
			t.Log(p.log)
		}
	})
	return p
}

func config(natsURL, jwks, secret, forward string) string {
	return fmt.Sprintf(`
node: node-a
listen:
  tcp: 127.0.0.1:0
  ws: 127.0.0.1:0
  allowed_origins: [https://app.example.com]
auth:
  issuer: %s
  audience: [%s, %s]
  jwks_url: %s
nats:
  url: %s
routes:
  ttl: 30s
services:
  - {id: 1, name: chat, timeout: 2s}
  - {id: 2, name: rooms, subject: rooms.v1, timeout: 1s}
limits:
  rate: 100
  burst: 100
drain:
  rate: 1000
  hint: try again
webhook:
  address: 127.0.0.1:0
  secrets: [%s]
  forward_url: %s
admin:
  address: 127.0.0.1:0
log:
  level: debug
lifecycle:
  shutdown_timeout: 10s
`, issuer, appID, otherApp, jwks, natsURL, secret, forward)
}

func get(t testing.TB, url string) (int, string) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func TestEndToEnd(t *testing.T) {
	natsURL := startNATS(t)
	w := startWard(t)
	be := startBackend(t, natsURL)
	secret := hail.NewSecret()
	forwarded := make(chan http.Header, 4)
	appBackend := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		forwarded <- r.Header
		rw.WriteHeader(http.StatusOK)
	}))
	defer appBackend.Close()
	p := startPier(t, config(natsURL, w.url, secret.Encode(), appBackend.URL))

	// A phone over TCP.
	phone, err := testclient.TCP(p.addrs["tcp"].String())
	if err != nil {
		t.Fatal(err)
	}
	defer phone.Close()
	if err := phone.Auth(w.token("ada", "sid-1", "dev-1", "ios", time.Minute)); err != nil {
		t.Fatal(err)
	}
	if phone.Welcome.Session != "sid-1" {
		t.Fatalf("welcome %+v", phone.Welcome)
	}

	// A forwarded request and its headers.
	f, err := phone.Call(moor.KindRequest, chat|1, 1, []byte("hello"), nil)
	if err != nil || f.Flags != 0 || string(f.Payload) != "ack:hello" {
		t.Fatalf("response %+v, %v", f, err)
	}
	req := <-be.seen
	for k, v := range map[string]string{
		gateway.HeaderUser: "ada", gateway.HeaderSession: "sid-1", gateway.HeaderDevice: "dev-1", gateway.HeaderPlatform: "ios",
		gateway.HeaderApp: appID, gateway.HeaderNode: "node-a", gateway.HeaderMethod: "1", gateway.HeaderCommand: fmt.Sprint(chat | 1),
	} {
		if req.Headers[k] != v {
			t.Errorf("header %s = %q, want %q", k, req.Headers[k], v)
		}
	}
	if req.Headers["traceparent"] == "" {
		t.Errorf("no trace context in %v", req.Headers)
	}

	// Errors: the backend's, and a service without responders.
	f, err = phone.Call(moor.KindRequest, chat|2, 2, nil, nil)
	if err != nil || f.Flags != moor.FlagError || string(f.Payload) != `{"code":"NOT_FOUND","message":"No such chat."}` {
		t.Fatalf("remote error %+v, %v", f, err)
	}
	<-be.seen
	f, err = phone.Call(moor.KindRequest, 2<<16|1, 3, nil, nil)
	if err != nil || string(f.Payload) != `{"code":"PIER_UNAVAILABLE"}` {
		t.Fatalf("no responders %+v, %v", f, err)
	}

	// Refresh in band.
	f, err = phone.Call(moor.KindRefresh, 0, 4, []byte(w.token("ada", "sid-1", "dev-1", "ios", time.Hour)), nil)
	if err != nil || f.Flags != 0 {
		t.Fatalf("refresh %+v, %v", f, err)
	}
	if expires, _ := moor.ParseExpiry(f.Payload); time.Until(expires) < 50*time.Minute {
		t.Fatalf("expiry %v", expires)
	}

	// Background, as the cluster's routes see it.
	if f, err = phone.Call(moor.KindRequest, gateway.CommandSetBackground, 5, []byte{1}, nil); err != nil || f.Flags != 0 {
		t.Fatalf("background %+v, %v", f, err)
	}
	routes, err := be.locator.Lookup(t.Context(), gateway.UserKey(appID, "ada"))
	if err != nil || len(routes) != 1 || !routes[0].Background || routes[0].Node != "node-a" {
		t.Fatalf("routes %+v, %v", routes, err)
	}

	// A browser over WebSocket, without a device ID.
	browser, resp, err := testclient.WS(t.Context(), "ws://"+p.addrs["ws"].String()+"/",
		http.Header{"Authorization": {"Bearer " + w.token("ada", "sid-2", "", "", time.Hour)}, "Origin": {"https://app.example.com"}})
	if err != nil {
		t.Fatalf("upgrade: %v %v", resp, err)
	}
	defer browser.Close()
	if err := browser.Auth(""); err != nil {
		t.Fatal(err)
	}
	if _, resp, err := testclient.WS(t.Context(), "ws://"+p.addrs["ws"].String()+"/",
		http.Header{"Origin": {"https://evil.example.com"}}); err == nil || resp.StatusCode != http.StatusForbidden {
		t.Fatalf("foreign origin: %v %v", resp, err)
	}

	// The same user, from ward's shared pool, signs in to another app on a
	// tablet whose device ID equals the phone's: neither replaces the other.
	tablet, err := testclient.TCP(p.addrs["tcp"].String())
	if err != nil {
		t.Fatal(err)
	}
	defer tablet.Close()
	if err := tablet.Auth(w.tokenFor(otherApp, "ada", "sid-3", "dev-1", "android", time.Hour)); err != nil {
		t.Fatal(err)
	}
	if f, err = tablet.Call(moor.KindRequest, chat|1, 1, []byte("hi"), nil); err != nil || f.Flags != 0 {
		t.Fatalf("tablet %+v, %v", f, err)
	}
	if req := <-be.seen; req.Headers[gateway.HeaderUser] != "ada" || req.Headers[gateway.HeaderApp] != otherApp {
		t.Fatalf("tablet headers %v", req.Headers)
	}

	// A backend pushes to every device of the user in its app, and only there.
	push := moor.Frame{Kind: moor.KindPush, Command: chat | 9, Payload: []byte("new message")}
	if err := be.router.Deliver(t.Context(), push, moor.Target{User: appID + ":ada"}); err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]*testclient.Client{"phone": phone, "browser": browser} {
		f, err := c.Next(moor.KindPush)
		if err != nil || f.Command != chat|9 || string(f.Payload) != "new message" {
			t.Fatalf("%s push %+v, %v", name, f, err)
		}
	}
	if err := be.router.Deliver(t.Context(), moor.Frame{Kind: moor.KindPush, Command: chat | 9, Payload: []byte("tablet")},
		moor.Target{User: otherApp + ":ada"}); err != nil {
		t.Fatal(err)
	}
	if f, err := tablet.Next(moor.KindPush); err != nil || string(f.Payload) != "tablet" {
		t.Fatalf("tablet push %+v, %v", f, err)
	}

	webhook := func(id, body string) {
		t.Helper()
		hook, _ := http.NewRequest(http.MethodPost, "http://"+p.addrs["webhook"].String()+"/hooks/ward", strings.NewReader(body))
		hook.Header.Set("Content-Type", "application/json")
		hail.SetHeaders(hook.Header, id, time.Now(), []byte(body), secret)
		hookResp, err := http.DefaultClient.Do(hook)
		if err != nil {
			t.Fatal(err)
		}
		hookResp.Body.Close()
		if hookResp.StatusCode != http.StatusOK {
			t.Fatalf("webhook: %d", hookResp.StatusCode)
		}
		if h := <-forwarded; h.Get("Webhook-Id") != id {
			t.Fatalf("forwarded headers %v", h)
		}
	}
	now := time.Now().UTC().Format(time.RFC3339)

	// ward ends the browser's session.
	webhook("msg_1", fmt.Sprintf(`{"type":"session.ended","timestamp":"%s","data":{"appId":%q,"userId":"ada","sessionId":"sid-2","reason":"logout"}}`, now, appID))
	f, err = browser.Next(moor.KindClose)
	if reason, text := moor.ParseClose(f.Payload); err != nil || reason != gateway.ReasonSessionEnded || text != "session ended: logout" {
		t.Fatalf("browser: %d %q %v", reason, text, err)
	}

	// The other app's user.deleted closes the tablet, and not the phone.
	webhook("msg_2", fmt.Sprintf(`{"type":"user.deleted","timestamp":"%s","data":{"appId":%q,"user":{"userId":"ada"}}}`, now, otherApp))
	f, err = tablet.Next(moor.KindClose)
	if reason, _ := moor.ParseClose(f.Payload); err != nil || reason != gateway.ReasonUserDeleted {
		t.Fatalf("tablet: %d %v", reason, err)
	}
	if f, err = phone.Call(moor.KindRequest, chat|1, 6, nil, nil); err != nil || f.Flags != 0 {
		t.Fatalf("phone after the other app's kick %+v, %v", f, err)
	}
	<-be.seen

	// Admin.
	admin := "http://" + p.addrs["admin"].String()
	if code, body := get(t, admin+"/readyz"); code != 200 {
		t.Fatalf("readyz %d %s", code, body)
	}
	if code, body := get(t, admin+"/metrics"); code != 200 || !strings.Contains(body, "pier_request_duration") || !strings.Contains(body, `moor_connections{`) || !strings.Contains(body, "go_goroutine_count") {
		t.Fatalf("metrics %d\n%s", code, body)
	}
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		code, status := get(t, admin+"/status")
		var st struct {
			Node        string
			Connections int
			Services    []string
		}
		if err := json.Unmarshal([]byte(status), &st); code != 200 || err != nil || st.Node != "node-a" || len(st.Services) != 2 {
			t.Fatalf("status %d %s", code, status)
		}
		if st.Connections == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("status %s", status)
		}
	}

	// Drain: the phone is asked to reconnect elsewhere.
	stopped := make(chan error, 1)
	go func() { stopped <- p.stop() }()
	f, err = phone.Next(moor.KindClose)
	if reason, text := moor.ParseClose(f.Payload); err != nil || reason != moor.ReasonReconnect || text != "try again" {
		t.Fatalf("drain: %d %q %v", reason, text, err)
	}
	if err := <-stopped; err != nil {
		t.Fatal(err)
	}
	if routes, _ := be.locator.Lookup(t.Context(), gateway.UserKey(appID, "ada")); len(routes) != 0 {
		t.Fatalf("routes left after drain: %+v", routes)
	}
}
