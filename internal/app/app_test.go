package app_test

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/mint"
	"github.com/luminyra/moor"
	pierapi "github.com/luminyra/pier/api"
	"github.com/luminyra/pier/internal/app"
	"github.com/luminyra/pier/internal/testclient"
	"github.com/luminyra/ward/event"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func run(t *testing.T, config string, env map[string]string) error {
	t.Helper()
	path := filepath.Join(t.TempDir(), "pier.toml")
	if err := os.WriteFile(path, []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	return app.Run(ctx, []string{"-config", path}, app.Options{
		Log: io.Discard, Lookup: func(k string) (string, bool) { v, ok := env[k]; return v, ok },
	})
}

func TestRunFailures(t *testing.T) {
	w := startWard(t)
	base := fmt.Sprintf("auth = { issuer = \"%s\", apps = [\"%s\"], jwks_url = %q }\nadmin = { disabled = true }\nlisten = { tcp = \"127.0.0.1:0\", ws = \"\" }\n", issuer, appID, w.url)
	for name, tc := range map[string]struct {
		config string
		want   string
	}{
		"invalid":   {"listen = { tcp = \"nope\" }\n" + strings.Replace(base, "listen = { tcp = \"127.0.0.1:0\", ws = \"\" }\n", "", 1), "listen.tcp"},
		"no nats":   {base + "nats = { url = \"nats://127.0.0.1:1\" }\n", "nats:"},
		"bad creds": {base + "nats = { url = \"nats://127.0.0.1:1\", creds_file = \"/nonexistent\" }\n", "nats:"},
		"tls":       {base + "tls = { cert_file = \"/nonexistent.pem\", key_file = \"/nonexistent.key\" }\n", "tls"},
		"jwks":      {strings.Replace(base, w.url, "http://ward.example.com/jwks", 1), "auth"},
		"telemetry": {base + "telemetry = { trace_sample_ratio = 2 }\n", "trace_sample_ratio"},
	} {
		t.Run(name, func(t *testing.T) {
			err := run(t, tc.config, nil)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %v, want %q", err, tc.want)
			}
		})
	}
	if err := app.Run(t.Context(), []string{"-h"}, app.Options{Log: io.Discard, Lookup: func(string) (string, bool) { return "", false }}); !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("help: %v", err)
	}
}

func TestProgram(t *testing.T) {
	program, triggers := app.Program(nil)
	if program.Name != "pier" || triggers != nil {
		t.Fatal("default program")
	}
	env := map[string]string{"PIER_CONSUL_KEY": "pier/config.toml", "PIER_CONSUL_ADDR": "127.0.0.1:8500"}
	program, triggers = app.Program(func(k string) (string, bool) { v, ok := env[k]; return v, ok })
	if len(program.Sources) != 1 || len(triggers) != 1 {
		t.Fatal("consul program")
	}
}

// TestTLSAndOrigins serves TLS on both listeners with the WebSocket upgrade
// open to any origin and the token query parameter turned off.
func TestTLSAndOrigins(t *testing.T) {
	natsURL := startNATS(t)
	w := startWard(t)
	ca, err := mint.NewCA("test")
	if err != nil {
		t.Fatal(err)
	}
	pair, err := ca.Issue(mint.Leaf{Hosts: []string{"127.0.0.1"}})
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	cert, key := filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	if err := os.WriteFile(cert, pair.Cert, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(key, pair.Key, 0o600); err != nil {
		t.Fatal(err)
	}
	p := startPier(t, fmt.Sprintf(`
node = "node-tls"
listen = { tcp = "127.0.0.1:0", ws = "127.0.0.1:0", allowed_origins = ["*"] }
tls = { cert_file = "%s", key_file = "%s" }
auth = { issuer = "%s", apps = ["%s"], jwks_url = %q }
nats = { url = %q }
admin = { address = "127.0.0.1:0", allow_remote = true }
`, cert, key, issuer, appID, w.url, natsURL))
	token := w.token("ada", "sid-1", "dev-1", "macos", time.Hour)

	dialer := tls.Dialer{Config: &tls.Config{InsecureSkipVerify: true}}
	raw, err := dialer.DialContext(t.Context(), "tcp", p.addrs["tcp"].String())
	if err != nil {
		t.Fatal(err)
	}
	conn := raw.(*tls.Conn)
	defer func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	}()
	if _, err := conn.Write(moor.AppendFrame(nil, moor.Frame{Kind: moor.KindAuth, ID: 1, Payload: []byte(token)})); err != nil {
		t.Fatal(err)
	}
	if f, err := moor.ReadFrame(conn, 1<<20); err != nil || f.Kind != moor.KindAuthOK {
		t.Fatalf("TLS auth: %+v %v", f, err)
	}
	if state := conn.ConnectionState(); state.NegotiatedProtocol != "" && state.NegotiatedProtocol != "http/1.1" {
		t.Fatalf("ALPN %q", state.NegotiatedProtocol)
	}

	// The query parameter is off, so the upgrade waits for an Auth frame.
	c, status, err := testclient.WSS(t.Context(), "wss://"+p.addrs["ws"].String()+"/?access_token="+token, http.Header{"Origin": {"https://anywhere.example"}})
	if err != nil {
		t.Fatalf("upgrade: %d %v", status, err)
	}
	defer c.Discard()
	if err := c.Auth(token); err != nil {
		t.Fatal(err)
	}

	code, body := get(t, "http://"+p.addrs["admin"].String()+"/status")
	if code != http.StatusOK || !strings.Contains(body, "node-tls") || !strings.Contains(body, `"identity_signing":false`) {
		t.Fatalf("status %d %s", code, body)
	}
}

func TestStatusLoopbackOnly(t *testing.T) {
	natsURL := startNATS(t)
	w := startWard(t)
	p := startPier(t, fmt.Sprintf(`
listen = { tcp = "127.0.0.1:0", ws = "" }
auth = { issuer = "%s", apps = ["%s"], jwks_url = %q }
nats = { url = %q }
admin = { address = "127.0.0.1:0" }
`, issuer, appID, w.url, natsURL))
	admin := p.addrs["admin"].String()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+admin+"/status", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Host = "pier.example.com"
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if err := resp.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("status by name: %d", resp.StatusCode)
	}
	if code, _ := get(t, "http://"+admin+"/status"); code != http.StatusOK {
		t.Fatalf("status: %d", code)
	}
	if code, _ := get(t, "http://"+admin+"/livez"); code != http.StatusOK {
		t.Fatalf("livez: %d", code)
	}
	if code, _ := get(t, "http://"+admin+"/v1/admin/status"); code != http.StatusNotFound {
		t.Fatalf("Deck status without a console audience: %d", code)
	}
}

func TestReload(t *testing.T) {
	natsURL := startNATS(t)
	w := startWard(t)
	config := fmt.Sprintf(`
listen = { tcp = "127.0.0.1:0", ws = "" }
auth = { issuer = "%s", apps = ["%s"], jwks_url = %q }
nats = { url = %q }
admin = { address = "127.0.0.1:0" }
`, issuer, appID, w.url, natsURL)
	p := startPier(t, config)
	status := "http://" + p.addrs["admin"].String() + "/status"
	write := func(doc string) {
		t.Helper()
		if err := os.WriteFile(p.path, []byte(doc), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	waitFor := func(what func() bool) {
		t.Helper()
		for deadline := time.Now().Add(10 * time.Second); !what(); time.Sleep(50 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("timed out\n%s", p.log)
			}
		}
	}
	write(config + "services = [{ id = 7, name = \"rooms\" }]\nlimits = { rate = 5, burst = 5 }\n")
	waitFor(func() bool { _, body := get(t, status); return strings.Contains(body, "7 rooms rooms") })

	write(config + "services = [{ id = 0, name = \"bad\" }]\n")
	waitFor(func() bool { return strings.Contains(p.log.String(), "configuration not reloaded") })

	write(strings.Replace(config, "admin = { address = \"127.0.0.1:0\" }", "admin = { address = \"127.0.0.1:0\" }\nnode = \"other\"", 1))
	waitFor(func() bool { return strings.Contains(p.log.String(), "needs a restart") })
	if _, body := get(t, status); strings.Contains(body, "rooms") {
		t.Fatalf("services kept after reload: %s", body)
	}
}

// TestEventsWaitForStream starts pier before ward has created its stream:
// pier consumes ward's events once the stream exists.
func TestEventsWaitForStream(t *testing.T) {
	natsURL := startNATS(t)
	w := startWard(t)
	p := startPier(t, fmt.Sprintf(`
listen = { tcp = "127.0.0.1:0", ws = "" }
auth = { issuer = "%s", apps = ["%s"], jwks_url = %q }
nats = { url = %q }
admin = { disabled = true }
ward = { events = { group = "pier-test" } }
`, issuer, appID, w.url, natsURL))
	waitLog(t, p.log, "no subscription")
	publish := wardStream(t, natsURL)
	waitSubscribed(t, p, 2) // one shared by the nodes, one of this node

	phone, err := testclient.TCP(t.Context(), p.addrs["tcp"].String())
	if err != nil {
		t.Fatal(err)
	}
	defer phone.Discard()
	if err := phone.Auth(w.token("bo", "sid-b", "dev-b", "android", time.Hour)); err != nil {
		t.Fatal(err)
	}
	publish("evt_9", event.UserUpdated, event.UserData{AppID: appID, User: event.User{UserID: "bo", Disabled: true}})
	f, err := phone.Next(moor.KindClose)
	if reason, _ := moor.ParseClose(f.Payload); err != nil || reason != moor.Reason(pierapi.ReasonUserDisabled) {
		t.Fatalf("disabled: %d %v", reason, err)
	}

	// pier serves on when the stream is deleted, and subscribes again.
	nc, err := natsgo.Connect(natsURL)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, _ := jetstream.New(nc)
	if err := js.DeleteStream(t.Context(), "WARD_EVENTS"); err != nil {
		t.Fatal(err)
	}
	publish = wardStream(t, natsURL)
	waitSubscribed(t, p, 4)
	phone, err = testclient.TCP(t.Context(), p.addrs["tcp"].String())
	if err != nil {
		t.Fatal(err)
	}
	defer phone.Discard()
	if err := phone.Auth(w.token("al", "sid-a", "dev-a", "android", time.Hour)); err != nil {
		t.Fatal(err)
	}
	publish("evt_10", event.UserUpdated, event.UserData{AppID: appID, User: event.User{UserID: "al", Disabled: true}})
	if _, err := phone.Next(moor.KindClose); err != nil {
		t.Fatalf("disabled after the stream was made anew: %v", err)
	}
}

// TestConnectionLimits runs pier as behind a gateway, whose word on where a
// connection comes from is taken.
func TestConnectionLimits(t *testing.T) {
	natsURL := startNATS(t)
	w := startWard(t)
	p := startPier(t, fmt.Sprintf(`
listen = { tcp = "", ws = "127.0.0.1:0", trusted_proxies = ["127.0.0.1"] }
auth = { issuer = "%s", apps = ["%s"], jwks_url = %q }
nats = { url = %q }
admin = { address = "127.0.0.1:0" }
connections = { max_waiting_per_source = 1, max_per_user = 1 }
`, issuer, appID, w.url, natsURL))
	from := func(ip string) (*testclient.Client, int, error) {
		return testclient.WS(t.Context(), "ws://"+p.addrs["ws"].String()+"/", http.Header{"Identity-Client-Ip": {ip}, "X-Forwarded-For": {"198.51.100.1"}})
	}
	one, _, err := from("192.0.2.1")
	if err != nil {
		t.Fatal(err)
	}
	// A second that waits behind the address takes the place of the first.
	first := one
	if one, _, err = from("192.0.2.1"); err != nil {
		t.Fatal(err)
	}
	if fr, err := first.Next(moor.KindClose); err != nil {
		t.Fatal(err)
	} else if reason, _ := moor.ParseClose(fr.Payload); reason != moor.ReasonOverloaded {
		t.Fatalf("the first that waits: %v", reason)
	}
	first.Discard()
	if err := one.Auth(w.token("ada", "sid-1", "dev-1", "ios", time.Hour)); err != nil {
		t.Fatal(err)
	}
	two, _, err := from("192.0.2.1")
	if err != nil {
		t.Fatal(err)
	}
	defer two.Discard()
	if reason, ok := testclient.ClosedReason(two.Auth(w.token("ada", "sid-2", "dev-2", "ios", time.Hour))); !ok || reason != moor.ReasonOverloaded {
		t.Fatalf("a second device: %v %v", reason, ok)
	}
	admin := "http://" + p.addrs["admin"].String()
	one.Discard()
	two.Discard()
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if _, body := get(t, admin+"/status"); strings.Contains(body, `"admission":{"total":0,"waiting":0,"sources":0,"users":0}`) {
			break
		} else if time.Now().After(deadline) {
			t.Fatalf("places not given back: %s", body)
		}
	}
	if _, body := get(t, admin+"/metrics"); !strings.Contains(body, `reason="waited_longest"`) || !strings.Contains(body, `reason="user"`) || !strings.Contains(body, `moor_close_reason="overloaded"`) {
		t.Fatalf("metrics:\n%s", body)
	}
	if n := strings.Count(p.log.String(), "connections refused"); n != 1 {
		t.Fatalf("%d lines of refusals", n)
	}
}

// TestLargeAnswer has a backend answer with more than a WebSocket carries:
// the client is told, and its connection goes on.
func TestLargeAnswer(t *testing.T) {
	natsURL := startNATS(t)
	w := startWard(t)
	be := startBackend(t, natsURL)
	p := startPier(t, fmt.Sprintf(`
listen = { tcp = "", ws = "127.0.0.1:0" }
auth = { issuer = "%s", apps = ["%s"], jwks_url = %q }
nats = { url = %q }
admin = { disabled = true }
connections = { max_frame_bytes = 4096 }
services = [{ id = 1, name = "chat" }]
`, issuer, appID, w.url, natsURL))
	c, status, err := testclient.WS(t.Context(), "ws://"+p.addrs["ws"].String()+"/", http.Header{"Authorization": {"Bearer " + w.token("ada", "sid-1", "dev-1", "ios", time.Hour)}})
	if err != nil {
		t.Fatal(status, err)
	}
	defer c.Discard()
	if err := c.Auth(""); err != nil {
		t.Fatal(err)
	}
	// The backend answers with four bytes more than it was sent.
	for i, n := range []int{4092, 4093, 4092} {
		f, err := c.Call(moor.KindRequest, chat|1, uint32(i+1), make([]byte, n), nil)
		if err != nil {
			t.Fatalf("%d bytes: %v", n, err)
		}
		<-be.seen
		if large := n > 4092; large != (string(f.Payload) == `{"code":"PIER_TOO_LARGE"}`) || !large && len(f.Payload) != 4096 {
			t.Fatalf("%d bytes: flags %d, %d bytes", n, f.Flags, len(f.Payload))
		}
	}
}

// TestEndedStaysOut has clients come back with the token they had when ward
// ended their session or disabled them, also at a node that started after.
func TestEndedStaysOut(t *testing.T) {
	natsURL := startNATS(t)
	w := startWard(t)
	publish := wardStream(t, natsURL)
	node := func(name string) *pier {
		p := startPier(t, fmt.Sprintf(`
node = "%s"
listen = { tcp = "", ws = "127.0.0.1:0" }
auth = { issuer = "%s", apps = ["%s"], jwks_url = %q }
nats = { url = %q }
admin = { disabled = true }
`, name, issuer, appID, w.url, natsURL))
		waitSubscribed(t, p, 2)
		return p
	}
	come := func(p *pier, token string) int {
		t.Helper()
		c, status, err := testclient.WS(t.Context(), "ws://"+p.addrs["ws"].String()+"/", http.Header{"Authorization": {"Bearer " + token}})
		if err == nil {
			c.Discard()
		}
		return status
	}
	ada, bob := w.token("ada", "sid-1", "dev-1", "ios", time.Hour), w.token("bob", "sid-2", "dev-2", "ios", time.Hour)
	first := node("node-1")
	if a, b := come(first, ada), come(first, bob); a != 101 || b != 101 {
		t.Fatal(a, b)
	}
	publish("evt_1", event.SessionEnded, event.SessionData{AppID: appID, UserID: "ada", SessionID: "sid-1", Reason: event.ReasonRevoked})
	publish("evt_2", event.UserUpdated, event.UserData{AppID: appID, User: event.User{UserID: "bob", Disabled: true}})
	out := func(p *pier, who, token string) {
		t.Helper()
		for deadline := time.Now().Add(10 * time.Second); come(p, token) != http.StatusUnauthorized; time.Sleep(20 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("%s still gets in\n%s", who, p.log)
			}
		}
	}
	out(first, "ada", ada)
	out(first, "bob", bob)
	if status := come(first, w.token("ada", "sid-3", "dev-1", "ios", time.Hour)); status != 101 {
		t.Fatalf("ada, signed in again: %d", status)
	}
	second := node("node-2")
	out(second, "ada", ada)
	out(second, "bob", bob)
	// The same node, started again, has forgotten nothing.
	if err := first.stop(); err != nil {
		t.Fatal(err)
	}
	out(node("node-1"), "ada", ada)
	publish("evt_3", event.UserUpdated, event.UserData{AppID: appID, User: event.User{UserID: "bob"}})
	for deadline := time.Now().Add(10 * time.Second); come(second, bob) != 101; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("bob, enabled again, stays out")
		}
	}
}

// waitSubscribed waits until pier has subscribed n times to ward's events.
func waitSubscribed(t *testing.T, p *pier, n int) {
	t.Helper()
	for deadline := time.Now().Add(15 * time.Second); strings.Count(p.log.String(), `"msg":"subscribed"`) < n; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("not subscribed %d times\n%s", n, p.log)
		}
	}
}
