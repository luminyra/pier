package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/errs"
	"github.com/luminyra/moor"
	"github.com/luminyra/obs/oteldove"
	"github.com/luminyra/obs/telemetry"
	pier "github.com/luminyra/pier/api"
	"github.com/luminyra/pier/internal/config"
	"github.com/luminyra/pier/internal/testclient"
	"github.com/luminyra/seal"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

const (
	issuer = "https://ward.test"
	app    = "app-1"
	other  = "app-2"
)

// keys signs tokens that a verifier of the same ring accepts.
type keys struct {
	t      testing.TB
	signer *seal.Signer
	ring   *seal.KeyRing
}

func newKeys(t testing.TB) *keys {
	t.Helper()
	key, err := seal.GenerateKey("ES256")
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
	return &keys{t: t, signer: signer, ring: ring}
}

// token signs an access token; claims holds sid, device_id and platform.
func (k *keys) token(user, aud string, ttl time.Duration, claims map[string]any) string {
	k.t.Helper()
	tok, err := k.signer.Sign(context.Background(), seal.Token{Subject: user, Audience: []string{aud}, TTL: ttl, Extra: claims})
	if err != nil {
		k.t.Fatal(err)
	}
	return tok
}

// expired signs a token that expired an hour ago.
func (k *keys) expired(user string, claims map[string]any) string {
	k.t.Helper()
	signer, err := seal.NewSigner(seal.SignerConfig{Issuer: issuer, Keys: k.ring, Type: "at+jwt", Now: func() time.Time { return time.Now().Add(-2 * time.Hour) }})
	if err != nil {
		k.t.Fatal(err)
	}
	tok, err := signer.Sign(context.Background(), seal.Token{Subject: user, Audience: []string{app}, TTL: time.Hour, Extra: claims})
	if err != nil {
		k.t.Fatal(err)
	}
	return tok
}

func (k *keys) verifier() *seal.Verifier {
	v, err := seal.NewVerifier(seal.VerifierConfig{Issuer: issuer, Audience: []string{app, other}, Keys: k.ring})
	if err != nil {
		k.t.Fatal(err)
	}
	return v
}

func device(sid, dev, platform string) map[string]any {
	m := map[string]any{}
	if sid != "" {
		m["sid"] = sid
	}
	if dev != "" {
		m["device_id"] = dev
	}
	if platform != "" {
		m["platform"] = platform
	}
	return m
}

// harness is a moor node with a Gateway in front of an in-process exchange.
type harness struct {
	t       *testing.T
	keys    *keys
	gw      *Gateway
	node    *moor.Server
	locator *locator
	reader  *sdkmetric.ManualReader
	seen    chan dove.Message
}

var quiet = slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelDebug}))

func newHarness(t *testing.T, limits config.Limits) *harness {
	t.Helper()
	h := &harness{t: t, keys: newKeys(t), locator: &locator{}, reader: sdkmetric.NewManualReader(), seen: make(chan dove.Message, 16)}
	exchange := dove.NewExchange(dove.ExchangeConfig{MaxPayload: 4096})
	t.Cleanup(func() {
		if err := exchange.Close(); err != nil {
			t.Error(err)
		}
	})
	calls, err := exchange.Answer("chat", "chat")
	if err != nil {
		t.Fatal(err)
	}
	responder := dove.NewResponder(calls, h.answer, dove.ResponderConfig{Concurrency: 4})
	if err := responder.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := responder.Close(); err != nil {
			t.Error(err)
		}
	})

	logger := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelDebug}))
	metrics := NewMetrics(sdkmetric.NewMeterProvider(sdkmetric.WithReader(h.reader)), logger, func() moor.Stats { return h.node.Stats() })
	h.gw = New(Options{
		Node: "node-1", Requester: oteldove.Requester(telemetry.New(telemetry.WithTracerProvider(sdktrace.NewTracerProvider()), telemetry.WithPropagator(propagation.TraceContext{})), exchange), MaxReply: 1024, Metrics: metrics, Logger: logger,
	})
	cfg := &config.Config{
		Services: []config.Service{
			{ID: 1, Name: "chat", Timeout: 300 * time.Millisecond},
			{ID: 2, Name: "ghost", Subject: "ghost.rpc"},
		},
		Limits: limits,
	}
	if err := h.gw.Apply(cfg); err != nil {
		t.Fatal(err)
	}
	h.node = &moor.Server{
		ListenTCP: "127.0.0.1:0", ListenWS: "127.0.0.1:0",
		Auth:    &Auth{Verifier: h.keys.verifier(), Apps: []string{app, other}, QueryParameter: "access_token"},
		Handler: h.gw.Handle, MaxFrameBytes: 1024 * 8,
		ErrorPayload: ErrorPayload,
		Observe:      metrics.Observe,
		Node:         "node-1",
		Locator:      h.locator,
		Logger:       logger,
	}
	if err := h.node.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := h.node.Close(); err != nil {
			t.Error(err)
		}
	})
	return h
}

// answer is the chat service: the method header picks what it does.
func (h *harness) answer(ctx context.Context, req dove.Message) (dove.Message, error) {
	select {
	case h.seen <- req:
	default:
	}
	switch req.Headers[pier.HeaderMethod] {
	case "1":
		return dove.Message{Payload: append([]byte("echo:"), req.Payload...)}, nil
	case "2":
		return dove.Message{}, errs.New("no such chat", errs.Code.Attr("NOT_FOUND"), errs.Public.Attr("No such chat."))
	case "3":
		return dove.Message{}, io.ErrUnexpectedEOF
	case "4":
		<-ctx.Done()
		return dove.Message{}, ctx.Err()
	case "6":
		return dove.Message{Payload: make([]byte, 1025)}, nil
	case "7":
		return dove.Message{Payload: make([]byte, 1024)}, nil
	case "5":
		return dove.Message{Payload: make([]byte, 8192)}, nil
	}
	return dove.Message{}, nil
}

func (h *harness) connect(token string) *testclient.Client {
	h.t.Helper()
	c, err := testclient.TCP(h.t.Context(), h.node.TCPAddr().String())
	if err != nil {
		h.t.Fatal(err)
	}
	h.t.Cleanup(c.Discard)
	if err := c.Auth(token); err != nil {
		h.t.Fatal(err)
	}
	return c
}

func (h *harness) user(name string) *testclient.Client {
	return h.connect(h.keys.token(name, app, time.Hour, device("sid-"+name, "dev-"+name, "ios")))
}

// errorOf decodes a failed Response.
func errorOf(t *testing.T, f moor.Frame) (code, message string) {
	t.Helper()
	if f.Flags&moor.FlagError == 0 {
		t.Fatalf("response %q is not an error", f.Payload)
	}
	var body struct{ Code, Message string }
	if err := json.Unmarshal(f.Payload, &body); err != nil {
		t.Fatalf("error payload %q: %v", f.Payload, err)
	}
	return body.Code, body.Message
}

// counted returns the data points of the metric name.
func (h *harness) metric(name string) metricdata.Aggregation {
	h.t.Helper()
	var rm metricdata.ResourceMetrics
	if err := h.reader.Collect(context.Background(), &rm); err != nil {
		h.t.Fatal(err)
	}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == name {
				return m.Data
			}
		}
	}
	return nil
}

// locator fails registrations while fail is set.
type locator struct {
	moor.MemoryLocator
	fail atomic.Bool
}

func (l *locator) Register(ctx context.Context, ttl time.Duration, routes ...moor.Route) error {
	if l.fail.Load() {
		return errors.New("locator down")
	}
	return l.MemoryLocator.Register(ctx, ttl, routes...)
}

type kicks struct {
	mu   sync.Mutex
	list []kick
	err  error
}

type kick struct {
	reason moor.Reason
	text   string
	target moor.Target
}

func (k *kicks) Kick(_ context.Context, reason moor.Reason, text string, targets ...moor.Target) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.err != nil {
		return k.err
	}
	for _, t := range targets {
		k.list = append(k.list, kick{reason, text, t})
	}
	return nil
}

func (k *kicks) all() []kick {
	k.mu.Lock()
	defer k.mu.Unlock()
	return append([]kick(nil), k.list...)
}
