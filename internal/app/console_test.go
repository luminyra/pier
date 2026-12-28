package app_test

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/pier/internal/testclient"
	"github.com/luminyra/seal"
)

// Run a real node and disconnect its otherwise healthy NATS broker. The
// authenticated status endpoint stays readable without exposing raw probes.
func TestConsoleNodeStatus(t *testing.T) {
	broker := startBroker(t)
	keys := startWard(t)
	p := startPier(t, fmt.Sprintf(`
node="deck-pier"
listen={tcp="127.0.0.1:0",ws=""}
auth={issuer=%q,apps=[%q],jwks_url=%q}
nats={url=%q}
services=[{id=7,name="chat",subject="chat.messages"}]
admin={address="127.0.0.1:0",console_app="operations",console_role="pier.read"}
ward.events.disabled=true
`, issuer, appID, keys.url, broker.ClientURL()))
	base := "http://" + p.addrs["admin"].String()
	token := func(aud, sub string, claims map[string]any) string {
		t.Helper()
		tok, err := keys.signer.Sign(t.Context(), seal.Token{Subject: sub, Audience: []string{aud}, Extra: claims})
		if err != nil {
			t.Fatal(err)
		}
		return tok
	}
	role := map[string]any{"roles": []string{"pier.read"}, "sid": "reader-session", "device_id": "desktop", "platform": "web"}
	operator := token("operations", "reader", role)
	const path = "/v1/admin/status"
	read := func(method, path, auth string, want int) []byte {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, base+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Host = "pier.private.test"
		if auth != "" {
			req.Header.Set("Authorization", "Bearer "+auth)
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		b, err := io.ReadAll(res.Body)
		if err != nil {
			t.Fatal(err)
		}
		if res.StatusCode != want {
			t.Fatalf("%s %s: status %d, want %d", method, path, res.StatusCode, want)
		}
		if method == "GET" && path == "/v1/admin/status" && res.Header.Get("Cache-Control") != "no-store" {
			t.Fatal("cacheable status response")
		}
		return b
	}
	read("GET", path, "", 401)
	read("GET", path, token(appID, "reader", role), 401)
	read("GET", path, token("operations", "reader", nil), 403)
	read("GET", path, token("operations", "reader", map[string]any{"org_roles": []string{"pier.read"}}), 403)
	read("GET", path, token("operations", "machine_123", role), 403)
	read("GET", "/status", operator, 403)
	read("POST", path, operator, 405)
	conn, err := testclient.TCP(t.Context(), p.addrs["tcp"].String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Discard()
	if err := conn.Auth(operator); err == nil {
		t.Fatal("console audience was admitted on the client listener")
	}
	var s struct {
		Ready, Live   bool
		Connected     bool `json:"nats_connected"`
		Node, Version string
		Services      []string
		Admission     map[string]int
	}
	status := func() {
		t.Helper()
		b := read("GET", path, operator, 200)
		if err := json.Unmarshal(b, &s); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(b), "nats://") || strings.Contains(string(b), keys.url) {
			t.Fatal("status exposed upstream address")
		}
	}
	status()
	if !s.Ready || !s.Live || !s.Connected || s.Node != "deck-pier" || s.Version != "test" || len(s.Services) != 1 || s.Services[0] != "7 chat chat.messages" || len(s.Admission) != 4 {
		t.Fatalf("unexpected snapshot: %+v", s)
	}
	broker.Shutdown()
	broker.WaitForShutdown()
	for until := time.Now().Add(5 * time.Second); ; time.Sleep(30 * time.Millisecond) {
		status()
		if s.Live && !s.Connected && !s.Ready {
			break
		}
		if time.Now().After(until) {
			t.Fatal("node did not report the disconnected broker")
		}
	}
	read("GET", "/readyz", "", 503)
}
