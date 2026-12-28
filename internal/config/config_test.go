package config_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/conf"
	pier "github.com/luminyra/pier/api"
	"github.com/luminyra/pier/internal/config"
	"github.com/luminyra/ward/event"
)

const minimal = `
auth = { issuer = "https://ward.example.com", apps = ["app-1"] }
`

func load(t *testing.T, doc string, env map[string]string) (config.Config, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "pier.toml")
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
		cfg.Routes.Bucket != "moor_routes" || cfg.Limits.Rate != 20 || cfg.Ward.Webhook.Path != "/hooks/ward" || cfg.Admin.Address != "127.0.0.1:9901" ||
		cfg.Auth.QueryParameter != "-" || cfg.Connections.MaxFrameBytes != 65536 ||
		cfg.Connections.MaxTotal != 10000 || cfg.Connections.MaxWaiting != 1000 || cfg.Connections.MaxWaitingPerNetwork != 60 || cfg.Connections.MaxPerNetwork != 600 || cfg.Connections.MaxWaitingPerSource != 20 || cfg.Connections.MaxPerSource != 200 || cfg.Connections.MaxPerUser != 10 ||
		cfg.Ward.Events.Stream != "WARD_EVENTS" || cfg.Ward.Events.SubjectPrefix != event.DefaultSubjectPrefix || cfg.Ward.Events.Group != "pier" || cfg.Ward.Events.Disabled {
		t.Fatalf("defaults: %+v", cfg)
	}
	// The defaults are those that backends share through pier/api.
	if cfg.NATS.RPCPrefix != pier.DefaultRPCPrefix || cfg.NATS.PushPrefix != pier.DefaultPushPrefix || cfg.Routes.Bucket != pier.DefaultRoutesBucket {
		t.Fatal("defaults differ from pier/api")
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
	for _, doc := range []string{"", "nope = 1\n" + minimal, minimal + "services =\n", "auth = \"[\"\n"} {
		if _, err := load(t, doc, nil); err == nil {
			t.Errorf("accepted %q", doc)
		}
	}
}

func TestNATSHost(t *testing.T) {
	if _, err := load(t, minimal+"\nnats = { url = \"nats\" }\n", nil); err == nil || !strings.Contains(err.Error(), "nats.url") {
		t.Errorf("a host alone: %v", err)
	}
}

func TestValidate(t *testing.T) {
	bad := minimal + `
node = "a.b"
listen = { tcp = "nope", ws = "", allowed_origins = ["*", "https://app.example.com", "app.example.com"], trusted_proxies = ["127.0.0.1", "quay"] }
tls = { reload_interval = "1s" }
nats = { rpc_prefix = "im.*", push_prefix = "im.*" }
routes = { bucket = "a.b", replicas = 9, ttl = "-1s" }
connections = { idle_timeout = "-1s", max_frame_bytes = -1, queue_size = -1, max_concurrency = -1, handler_timeout = "2s", max_total = -1, max_waiting = -1, max_waiting_per_network = -1, max_per_network = -1, max_waiting_per_source = -1, max_per_source = -1, max_per_user = -1 }
drain = { rate = -1 }
services = [{ id = 0, name = "chat" }, { id = 1, name = "chat", subject = "a b", timeout = "3s" }, { id = 1, name = "" }]
limits = { rate = 1, burst = -1, max_sessions = 0 }
ward = { token_ttl = "0s", events = { stream = "a.b", subject_prefix = "ward.>", group = "x y" }, webhook = { address = "127.0.0.1:9901", path = "hooks", secrets = ["whsec_not base64!"], app_secrets = { app-9 = [] } } }
`
	_, err := load(t, bad, nil)
	if err == nil {
		t.Fatal("accepted")
	}
	for _, field := range []string{"node", "listen.tcp", "allowed_origins[2]", "tls", "rpc_prefix", "push_prefix", "routes.bucket", "routes.replicas",
		"routes.ttl", "idle_timeout", "max_frame_bytes", "queue_size", "max_concurrency", "max_total", "max_waiting", "max_waiting_per_network", "max_per_network", "max_waiting_per_source", "max_per_source", "max_per_user", "trusted_proxies[1]", "drain.rate", "services[0].id",
		"services[1].name", "services[1].subject", "services[1].timeout", "services[2].id", "services[2].name", "limits",
		"max_sessions", "ward.token_ttl", "ward.events.stream", "ward.events.subject_prefix", "ward.events.group",
		"ward.webhook.address", "ward.webhook.path", "ward.webhook.secrets", "ward.webhook.app_secrets.app-9"} {
		if !strings.Contains(err.Error(), field) {
			t.Errorf("no problem with %s in\n%v", field, err)
		}
	}

	for _, doc := range []string{
		"auth = { issuer = \"x\", apps = [\"\", \"a:b\"], jwks_url = \"x\", leeway = \"-1s\", query_parameter = \"\", identity = { secret = \"s\", secret_file = \"f\" } }\nlisten = { tcp = \"\", ws = \"\" }\nnats = { url = \"\" }\nadmin = { address = \"nope\" }\nlimits = { rate = -1 }\nward = { webhook = { address = \":1\" } }",
		"auth = { issuer = \"https://i\", apps = [\"a\"], jwks_url = \"http://ward:8080/keys\", identity = { secret = \"c2hvcnQ=\" } }\nward = { webhook = { secrets = [\"x\"] } }",
	} {
		_, err := load(t, doc, nil)
		if err == nil {
			t.Errorf("accepted %s", doc)
		}
	}
	_, err = load(t, "auth = { issuer = \"x\", apps = [\"\", \"a:b\"], jwks_url = \"x\", leeway = \"-1s\", query_parameter = \"\", identity = { secret = \"s\", secret_file = \"f\" } }\nlisten = { tcp = \"\", ws = \"\" }\nnats = { url = \"\" }\nadmin = { address = \"nope\" }\nlimits = { rate = -1 }\nward = { webhook = { address = \":1\" } }", nil)
	for _, field := range []string{"auth.issuer", "auth.apps[0]", "auth.apps[1]", "auth.jwks_url", "auth.leeway", "query_parameter", "auth.identity", "listen", "nats.url", "admin.address", "limits.rate", "ward.webhook.secrets"} {
		if err == nil || !strings.Contains(err.Error(), field) {
			t.Errorf("no problem with %s in\n%v", field, err)
		}
	}
	_, err = load(t, "auth = { issuer = \"https://i\", apps = [\"a\"], jwks_url = \"http://ward:8080/keys\", identity = { secret = \"c2hvcnQ=\" } }\nward = { webhook = { secrets = [\"x\"] } }", nil)
	for _, field := range []string{"auth.jwks_url", "auth.identity.secret", "ward.webhook.address"} {
		if err == nil || !strings.Contains(err.Error(), field) {
			t.Errorf("no problem with %s in\n%v", field, err)
		}
	}
	if _, err := load(t, "auth = { issuer = \"https://i\", apps = [] }", nil); err == nil || !strings.Contains(err.Error(), "auth.apps") {
		t.Errorf("no apps: %v", err)
	}

	good := strings.Replace(minimal, ` }`, `, jwks_url = "http://127.0.0.1:8081/.well-known/jwks.json", identity = { secret = "BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcH" } }`, 1) + `
tls = { cert_file = "c.pem", key_file = "k.pem" }
ward = { events = { disabled = true, stream = "a.b" }, webhook = { address = ":8080", app_secrets = { app-1 = ["whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw"] } } }
services = [{ id = 1, name = "chat", timeout = "2s" }]
`
	cfg, err := load(t, good, nil)
	if err != nil {
		t.Fatal(err)
	}
	if secret, err := cfg.Auth.Identity.Load(); err != nil || len(secret) != 48 {
		t.Fatalf("secret %d bytes, %v", len(secret), err)
	}
	if secret, err := (config.Identity{}).Load(); err != nil || secret != nil {
		t.Fatalf("no secret: %v %v", secret, err)
	}
	if _, err := config.DecodeSecret("not base64!"); err == nil {
		t.Fatal("decoded")
	}
}

// Those who have not signed in may not take every place.
func TestWaitingBelowTotal(t *testing.T) {
	for doc, ok := range map[string]bool{"max_total = 100": false, "max_total = 100, max_waiting = 100": false, "max_total = 100, max_waiting = 0": false, "max_total = 100, max_waiting = 99": true, "max_total = 0, max_waiting = 0": true} {
		if _, err := load(t, minimal+"\nconnections = { "+doc+" }\n", nil); (err == nil) != ok || err != nil && !strings.Contains(err.Error(), "max_waiting") {
			t.Errorf("%s: %v", doc, err)
		}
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

func TestConsoleConfig(t *testing.T) {
	cfg, err := load(t, minimal, map[string]string{"PIER_ADMIN_CONSOLE_APP": "operations"})
	if err != nil || cfg.Admin.ConsoleApp != "operations" || cfg.Admin.ConsoleRole != "pier.viewer" {
		t.Fatalf("console config = %+v, err = %v", cfg.Admin, err)
	}
	for _, doc := range []string{
		`admin = { console_app = "multiple apps" }`,
		`admin = { console_app = "operations", console_role = "two roles" }`,
		`admin = { console_app = "operations", console_role = "" }`,
	} {
		if _, err := load(t, minimal+doc, nil); err == nil {
			t.Errorf("accepted %s", doc)
		}
	}
}
