package config_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/conf"
	"github.com/luminyra/pier/internal/config"
)

const minimal = `
auth:
  issuer: https://ward.example.com
  audience: [app-1]
  jwks_url: https://ward.example.com/.well-known/jwks.json
`

func load(t *testing.T, doc string, env map[string]string) (config.Config, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "pier.yaml")
	if err := os.WriteFile(path, []byte(doc), 0o600); err != nil {
		t.Fatal(err)
	}
	return conf.Load[config.Config](
		conf.File(path, config.Decode),
		conf.Lookup("PIER", func(k string) (string, bool) { v, ok := env[k]; return v, ok }),
	)
}

func TestDefaults(t *testing.T) {
	cfg, err := load(t, minimal, nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Listen.TCP != ":7000" || cfg.Listen.WS != ":7001" || cfg.NATS.RPCPrefix != "im.rpc" || cfg.NATS.PushPrefix != "im.push" ||
		cfg.Routes.Bucket != "moor_routes" || cfg.Limits.Rate != 20 || cfg.Webhook.Path != "/hooks/ward" || cfg.Admin.Address != "127.0.0.1:9901" ||
		cfg.Auth.QueryParameter != "access_token" || cfg.Connections.MaxFrameBytes != 65536 {
		t.Fatalf("defaults: %+v", cfg)
	}
	cfg, err = load(t, minimal, map[string]string{"PIER_NODE": "pier-0", "PIER_LIMITS_RATE": "5"})
	if err != nil || cfg.Node != "pier-0" || cfg.Limits.Rate != 5 {
		t.Fatalf("env: %+v %v", cfg, err)
	}
	s := config.Service{Name: "chat"}
	if s.SubjectOf() != "chat" || s.TimeoutOf() != config.DefaultServiceTimeout {
		t.Fatal("service defaults")
	}
	s = config.Service{Name: "chat", Subject: "chat.v2", Timeout: time.Second}
	if s.SubjectOf() != "chat.v2" || s.TimeoutOf() != time.Second {
		t.Fatal("service settings")
	}
}

func TestDecodeStrict(t *testing.T) {
	for _, doc := range []string{"", "nope: 1\n" + minimal, minimal + "services:\n", "auth: [\n"} {
		if _, err := load(t, doc, nil); err == nil {
			t.Errorf("accepted %q", doc)
		}
	}
}

func TestValidate(t *testing.T) {
	bad := minimal + `
node: a.b
listen:
  tcp: nope
  ws: ""
  allowed_origins: ["*", "https://app.example.com", "app.example.com"]
tls:
  reload_interval: 1s
nats:
  rpc_prefix: im.*
  push_prefix: im.*
routes:
  bucket: a.b
  replicas: 9
  ttl: -1s
connections:
  idle_timeout: -1s
  max_frame_bytes: -1
  queue_size: -1
  max_concurrency: -1
  handler_timeout: 2s
drain:
  rate: -1
services:
  - {id: 0, name: chat}
  - {id: 1, name: chat, subject: "a b", timeout: 3s}
  - {id: 1, name: ""}
limits:
  rate: 1
  burst: -1
  max_sessions: 0
webhook:
  address: 127.0.0.1:9901
  path: hooks
  secrets: ["whsec_not base64!"]
  forward_url: ftp://x
  forward_timeout: -1s
`
	_, err := load(t, bad, nil)
	if err == nil {
		t.Fatal("accepted")
	}
	for _, field := range []string{"node", "listen.tcp", "allowed_origins[2]", "tls", "rpc_prefix", "push_prefix", "routes.bucket", "routes.replicas",
		"routes.ttl", "idle_timeout", "max_frame_bytes", "queue_size", "max_concurrency", "drain.rate", "services[0].id",
		"services[1].name", "services[1].subject", "services[1].timeout", "services[2].id", "services[2].name", "limits",
		"max_sessions", "webhook.address", "webhook.path", "secrets[0]", "forward_url", "forward_timeout"} {
		if !strings.Contains(err.Error(), field) {
			t.Errorf("no problem with %s in\n%v", field, err)
		}
	}

	for _, doc := range []string{
		"auth: {issuer: '', audience: ['', 'a:b'], jwks_url: 'x', algorithms: [HS256], leeway: -1s, query_parameter: ''}\nlisten: {tcp: '', ws: ''}\nnats: {url: ''}\nadmin: {address: nope}\nlimits: {rate: -1}\nwebhook: {address: ':1'}",
	} {
		_, err := load(t, doc, nil)
		for _, field := range []string{"auth.issuer", "auth.audience[0]", "auth.audience[1]", "auth.jwks_url", "auth.algorithms[0]", "auth.leeway", "query_parameter", "listen", "nats.url", "admin.address", "limits.rate", "webhook.secrets"} {
			if err == nil || !strings.Contains(err.Error(), field) {
				t.Errorf("no problem with %s in\n%v", field, err)
			}
		}
	}
	if _, err := load(t, "auth: {issuer: i, audience: [], jwks_url: 'https://x'}", nil); err == nil || !strings.Contains(err.Error(), "auth.audience") {
		t.Errorf("empty audience: %v", err)
	}

	good := minimal + `
tls: {cert_file: c.pem, key_file: k.pem}
webhook:
  address: :8080
  secrets: [whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw]
  forward_url: http://backend/hooks
services:
  - {id: 1, name: chat, timeout: 2s}
`
	cfg, err := load(t, good, nil)
	if err != nil {
		t.Fatal(err)
	}
	if n := len(cfg.Webhook.WebhookSecrets()); n != 1 {
		t.Fatalf("%d secrets", n)
	}
}

func TestNodeID(t *testing.T) {
	env := func(m map[string]string) func(string) (string, bool) {
		return func(k string) (string, bool) { v, ok := m[k]; return v, ok }
	}
	host := func(name string) func() (string, error) { return func() (string, error) { return name, nil } }
	c := &config.Config{}
	for _, tc := range []struct {
		env  map[string]string
		host string
		want string
	}{
		{map[string]string{"POD_NAME": "pier-7"}, "h", "pier-7"},
		{nil, "mac.local", "mac-local"},
		{nil, "", "pier"},
	} {
		if got := c.NodeID(env(tc.env), host(tc.host)); got != tc.want {
			t.Errorf("%v %q: %q, want %q", tc.env, tc.host, got, tc.want)
		}
	}
	if (&config.Config{Node: "n"}).NodeID(nil, nil) != "n" || (&config.Config{}).NodeID(nil, nil) == "" {
		t.Fatal("node")
	}
	if config.Token("a b.c*d>é") != "a-b-c-d--" || !config.ValidSubject("im.rpc") || config.ValidSubject("im..rpc") || config.ValidToken("") {
		t.Fatal("tokens")
	}
}
