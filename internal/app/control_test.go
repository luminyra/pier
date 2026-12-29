package app_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/luminyra/moor"
	"github.com/luminyra/pier/internal/control"
	"github.com/luminyra/pier/internal/testclient"
	"github.com/luminyra/seal"
)

func TestControlAndGateways(t *testing.T) {
	broker, keys := startBroker(t), startWard(t)
	backend := startBackend(t, broker.ClientURL())
	configFor := func(node string) string {
		return fmt.Sprintf(`
node=%q
listen={tcp="127.0.0.1:0",ws=""}
auth={issuer=%q,apps=[%q],jwks_url=%q}
nats={url=%q}
services=[{id=1,name="chat"}]
admin={address="127.0.0.1:0",console_app="operations"}
ward.events.disabled=true
`, node, issuer, appID, keys.url, broker.ClientURL())
	}
	cp := startPierMode(t, configFor("central"), "control")
	if len(cp.addrs) != 1 || cp.addrs["admin"] == nil {
		t.Fatalf("control bound client listeners: %v", cp.addrs)
	}
	token := func(user, role string) string {
		t.Helper()
		tok, err := keys.signer.Sign(t.Context(), seal.Token{Subject: user, Audience: []string{"operations"}, Extra: map[string]any{"roles": []string{role}, "sid": "admin-secret"}})
		if err != nil {
			t.Fatal(err)
		}
		return tok
	}
	viewer, operator := token("viewer", "pier.viewer"), token("operator", "pier.operator")
	client := &http.Client{Timeout: 8 * time.Second}
	call := func(auth, path string, payload any, want int, out any) {
		t.Helper()
		method := "GET"
		var body []byte
		if payload != nil {
			method = "POST"
			var err error
			body, err = json.Marshal(payload)
			if err != nil {
				t.Fatal(err)
			}
		}
		req, err := http.NewRequestWithContext(t.Context(), method, "http://"+cp.addrs["admin"].String()+"/v1/admin/"+path, bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		if auth != "" {
			req.Header.Set("Authorization", "Bearer "+auth)
		}
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		b, err := io.ReadAll(res.Body)
		if err != nil {
			t.Fatal(err)
		}
		if res.StatusCode != want || res.Header.Get("Cache-Control") != "no-store" {
			t.Fatalf("%s %s got %d, want %d: %s", method, path, res.StatusCode, want, b)
		}
		for _, s := range []string{"admin-secret", "session-secret", operator} {
			if bytes.Contains(b, []byte(s)) {
				t.Fatalf("%s leaked a credential", path)
			}
		}
		if out != nil {
			if err = json.Unmarshal(b, out); err != nil {
				t.Fatalf("%s: %v", path, err)
			}
		}
	}
	call("", "status", nil, 401, nil)
	call(token("machine_123", "pier.operator"), "cluster", nil, 403, nil)
	call(token("viewer", "wrong"), "status", nil, 403, nil)
	call(viewer, "devices?node=west", nil, 403, nil)
	call(viewer, "audit", nil, 403, nil)
	call(viewer, "publish", struct{}{}, 403, nil)
	call(operator, "unknown", nil, 404, nil)
	var status map[string]any
	call(viewer, "status", nil, 200, &status)
	if status["control"] != true || status["can_write"] != false || status["node"] != "central" {
		t.Fatalf("viewer: %v", status)
	}
	var events struct{ Events []control.Event }
	call(operator, "audit", nil, 200, &events)
	if events.Events == nil || len(events.Events) != 0 {
		t.Fatalf("empty audit: %v", events)
	}
	var cluster control.Cluster
	call(viewer, "cluster", nil, 200, &cluster)
	if cluster.Nodes == nil || len(cluster.Nodes) != 0 || len(cluster.Releases) != 1 || cluster.Releases[0].Actor != "bootstrap" {
		t.Fatalf("bootstrap: %+v", cluster)
	}
	west := startPierMode(t, configFor("west"), "gateway")
	startPierMode(t, configFor("east"), "gateway")
	await := func(revision uint64, draining bool) {
		t.Helper()
		for end := time.Now().Add(8 * time.Second); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
			call(viewer, "cluster", nil, 200, &cluster)
			if len(cluster.Nodes) != 2 {
				continue
			}
			a, b := cluster.Nodes[0], cluster.Nodes[1]
			if a.Node == "east" && b.Node == "west" && a.Online && b.Online && a.Ready && b.Ready != draining && b.Draining == draining && b.AppliedDrain == draining && a.Revision == revision && b.Revision == revision {
				return
			}
		}
		t.Fatalf("no ack for %d drain=%v: %+v", revision, draining, cluster)
	}
	first := cluster.Releases[0]
	await(first.Revision, false)
	call(operator, "status", nil, 200, &status)
	if status["can_write"] != true {
		t.Fatal("missing operator flag")
	}
	for _, p := range []string{"publish", "rollback", "drain", "kick"} {
		call(operator, p, map[string]any{"unexpected": "session-secret"}, 400, nil)
	}
	call(operator, "devices?node=west&offset=-1", nil, 400, nil)
	call(operator, "devices?node=unknown", nil, 503, nil)
	call(operator, "drain", map[string]any{"node": "missing", "draining": true}, 409, nil)
	call(operator, "rollback", map[string]any{"base": first.Revision, "revision": first.Revision}, 400, nil)
	policy := first.Policy
	policy.Services = []control.Service{{ID: 0, Name: "messages", Subject: "chat", TimeoutMS: 500}}
	policy.Limits.Rate = 0.001
	policy.Limits.Burst = 1
	pub := map[string]any{"base": first.Revision, "services": policy.Services, "limits": policy.Limits}
	call(operator, "publish", pub, 400, nil)
	policy.Services[0].ID = 3
	var rev struct{ Revision uint64 }
	call(operator, "publish", pub, 200, &rev)
	call(operator, "publish", pub, 409, nil)
	await(rev.Revision, false)
	login := func() *testclient.Client {
		t.Helper()
		c, err := testclient.TCP(t.Context(), west.addrs["tcp"].String())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(c.Discard)
		if err = c.Auth(keys.token("ada", "session-secret", "phone", "ios", time.Minute)); err != nil {
			t.Fatal(err)
		}
		return c
	}
	phone := login()
	send := func(c *testclient.Client, command uint32) {
		t.Helper()
		f, err := c.Call(moor.KindRequest, command, 1, []byte("hello"), nil)
		if err != nil || f.Flags != 0 || string(f.Payload) != "ack:hello" {
			t.Fatalf("response %+v, %v", f, err)
		}
		<-backend.seen
	}
	send(phone, 3<<16|1)
	if f, err := phone.Call(moor.KindRequest, 3<<16|1, 2, []byte("hello"), nil); err != nil || f.Flags != moor.FlagError || !bytes.Contains(f.Payload, []byte("PIER_RATE_LIMITED")) {
		t.Fatalf("published limit: %+v, %v", f, err)
	}
	target := func(previous string) control.Target {
		t.Helper()
		var p control.Page
		for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
			call(operator, "devices?node=west&offset=0", nil, 200, &p)
			if p.Total == 1 && len(p.Devices) == 1 {
				d := p.Devices[0]
				if d.Connection != "" && d.Connection != previous && d.Device == "phone" && d.User == appID+":ada" {
					return control.Target{Node: "west", User: d.User, Device: d.Device, Connection: d.Connection}
				}
			}
		}
		t.Fatalf("devices: %+v", p)
		return control.Target{}
	}
	old := target("")
	phone = login()
	current := target(old.Connection)
	call(operator, "kick", old, 409, nil)
	call(operator, "rollback", map[string]any{"base": rev.Revision, "revision": first.Revision}, 200, &rev)
	await(rev.Revision, false)
	send(phone, chat|1)
	call(operator, "kick", current, 200, nil)
	expectClose := func(c *testclient.Client, why moor.Reason) {
		t.Helper()
		f, err := c.Next(moor.KindClose)
		if reason, _ := moor.ParseClose(f.Payload); err != nil || reason != why {
			t.Fatalf("close %v want %v, %v", reason, why, err)
		}
	}
	expectClose(phone, moor.ReasonKicked)
	phone = login()
	drain := map[string]any{"node": "west", "draining": true}
	call(operator, "drain", drain, 200, nil)
	await(rev.Revision, true)
	expectClose(phone, moor.ReasonReconnect)
	if err := west.stop(); err != nil {
		t.Fatal(err)
	}
	if err := cp.stop(); err != nil {
		t.Fatal(err)
	}
	cp = startPierMode(t, configFor("central"), "control")
	west = startPierMode(t, configFor("west"), "gateway")
	rejected, err := testclient.TCP(t.Context(), west.addrs["tcp"].String())
	if err != nil {
		t.Fatal(err)
	}
	defer rejected.Discard()
	if err = rejected.Auth(keys.token("ada", "session-secret", "phone", "ios", time.Minute)); err == nil {
		t.Fatal("gateway restart ignored drain")
	}
	drain["draining"] = false
	call(operator, "drain", drain, 200, nil)
	await(rev.Revision, false)
	send(login(), chat|1)
	call(operator, "audit", nil, 200, &events)
	if len(events.Events) < 12 || events.Events[0].Action != "resume" || events.Events[0].Actor != "operator" || events.Events[0].Result != "ok" || events.Events[0].At.IsZero() {
		t.Fatalf("audit: %+v", events)
	}
}
