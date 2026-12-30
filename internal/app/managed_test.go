package app_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/pier/internal/app"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func managedConfig(node, natsURL, jwksURL string) string {
	return fmt.Sprintf(`
node=%q
listen={tcp="127.0.0.1:0",ws=""}
auth={issuer=%q,apps=[%q],jwks_url=%q}
nats={url=%q}
admin={address="127.0.0.1:0",console_app="operations"}
`, node, issuer, appID, jwksURL, natsURL)
}

// A second process with the name of a live gateway is refused before it
// touches what is the first one's, above all the consumer of what ward ended.
func TestGatewayNameTaken(t *testing.T) {
	natsURL, w := startNATS(t), startWard(t)
	wardStream(t, natsURL)
	config := managedConfig("west", natsURL, w.url) + "services=[{id=1,name=\"chat\"}]\n"
	startPierMode(t, config, "control")
	first := startPierMode(t, config, "gateway")

	nc, err := natsgo.Connect(natsURL)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	made := func() time.Time {
		t.Helper()
		for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
			stream, err := js.Stream(t.Context(), "WARD_EVENTS")
			if err != nil {
				t.Fatal(err)
			}
			for info := range stream.ListConsumers(t.Context()).Info() {
				if strings.Contains(info.Name, "ended") {
					return info.Created
				}
			}
		}
		t.Fatal("no consumer of what ward ended")
		return time.Time{}
	}
	before := made()

	path := filepath.Join(t.TempDir(), "pier.toml")
	if err := os.WriteFile(path, []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	log := &logBuffer{}
	err = app.Run(ctx, []string{"gateway", "-config", path}, app.Options{Log: log, Lookup: func(string) (string, bool) { return "", false }})
	if err == nil || !strings.Contains(err.Error(), "another live gateway has this node name") {
		t.Fatalf("the second process: %v\n%s", err, log)
	}
	if after := made(); !after.Equal(before) {
		t.Errorf("the consumer was made anew at %s, was %s", after, before)
	}
	if strings.Contains(first.log.String(), "heartbeat failed") {
		t.Errorf("the first process noticed:\n%s", first.log)
	}

	// Stopped in good order, it leaves the name to the next one at once.
	if err := first.stop(); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	startPierMode(t, config, "gateway")
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("a restart took %s", took)
	}
}

// Gateways take the release of a bucket that was made anew, and say what is
// in effect rather than what their file has.
func TestGatewayFollowsRecreatedBucket(t *testing.T) {
	natsURL, w := startNATS(t), startWard(t)
	config := managedConfig("west", natsURL, w.url) + "ward.events.disabled=true\n"
	central := managedConfig("central", natsURL, w.url) + "ward.events.disabled=true\n"
	cp := startPierMode(t, central+`services=[{id=1,name="chat"}]`, "control")
	west := startPierMode(t, config, "gateway")
	if strings.Contains(west.log.String(), "decides these settings") {
		t.Errorf("a file without services or limits was said to have some:\n%s", west.log)
	}

	nc, err := natsgo.Connect(natsURL)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	nodes, err := js.KeyValue(t.Context(), "moor_routes_nodes")
	if err != nil {
		t.Fatal(err)
	}
	// Past revision 1, so that the new bucket's first one is lower.
	releases, err := js.KeyValue(t.Context(), "moor_routes_releases")
	if err != nil {
		t.Fatal(err)
	}
	e, err := releases.Get(t.Context(), "current")
	if err != nil {
		t.Fatal(err)
	}
	last := e.Revision()
	for range 3 {
		if last, err = releases.Update(t.Context(), "current", e.Value(), last); err != nil {
			t.Fatal(err)
		}
	}
	waitRevision := func(want uint64) {
		t.Helper()
		var n struct{ Revision uint64 }
		for end := time.Now().Add(15 * time.Second); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
			if e, err := nodes.Get(t.Context(), "d2VzdA"); err == nil { // west
				_ = json.Unmarshal(e.Value(), &n)
			}
			if n.Revision == want {
				return
			}
		}
		t.Fatalf("the gateway runs revision %d, not %d\n%s", n.Revision, want, west.log)
	}
	waitRevision(last)

	if err := cp.stop(); err != nil {
		t.Fatal(err)
	}
	if err := js.DeleteKeyValue(t.Context(), "moor_routes_releases"); err != nil {
		t.Fatal(err)
	}
	waitLog(t, west.log, "keeping the last applied policy")
	startPierMode(t, central+`services=[{id=1,name="chat"},{id=2,name="calls"}]`, "control")
	waitRevision(1)

	// The file's one service is not what runs.
	if err := os.WriteFile(west.path, []byte(config+"services=[{id=9,name=\"mine\"}]\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	waitLog(t, west.log, `"configuration reloaded","node":"west","services":2`)
	waitLog(t, west.log, `"settings":["services"]`)
}
