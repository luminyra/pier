package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/pier/internal/config"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

var quiet = slog.New(slog.DiscardHandler)

func startNATS(t *testing.T, o server.Options) string {
	t.Helper()
	o.Host, o.Port, o.JetStream, o.StoreDir, o.NoLog, o.NoSigs = "127.0.0.1", -1, true, t.TempDir(), true, true
	s, err := server.NewServer(&o)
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

func connect(t *testing.T, url string, opts ...nats.Option) (*nats.Conn, jetstream.JetStream) {
	t.Helper()
	nc, err := nats.Connect(url, append(opts, nats.ErrorHandler(func(*nats.Conn, *nats.Subscription, error) {}))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	return nc, js
}

func testConfig() *config.Config {
	return &config.Config{
		Routes:   config.Routes{Bucket: "routes", Replicas: 1},
		Admin:    config.Admin{AuditRetention: time.Hour},
		Services: []config.Service{{ID: 1, Name: "chat"}},
		Limits:   config.Limits{Rate: 1, Burst: 1, MaxSessions: 10},
	}
}

func openStore(t *testing.T, js jetstream.JetStream, provision bool) *Store {
	t.Helper()
	s, err := Open(t.Context(), js, testConfig(), provision, quiet)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// A bucket that was deleted and made anew counts its revisions from 1 again.
// Its release is a later one than any of the bucket before.
func TestLatestOfRecreatedBucket(t *testing.T) {
	_, js := connect(t, startNATS(t, server.Options{}))
	ctx := t.Context()
	control := openStore(t, js, true)
	policy := Policy{Services: []Service{{ID: 1, Name: "old"}}, Limits: config.Limits{MaxSessions: 1}}
	for base := range uint64(3) {
		if _, err := control.Publish(ctx, testConfig(), "ada", base+1, policy); err != nil {
			t.Fatal(err)
		}
	}
	gateway := openStore(t, js, false)
	var f follower
	take := func(current Release) (Release, bool) {
		t.Helper()
		next, err := gateway.latest(ctx, current)
		if err != nil {
			t.Fatal(err)
		}
		ok, err := f.take(current, next)
		if err != nil {
			t.Fatal(err)
		}
		return next, ok
	}
	first, ok := take(Release{})
	if !ok || first.Revision != 4 || first.History.IsZero() {
		t.Fatalf("first = %+v, %v", first, ok)
	}
	if again, ok := take(first); ok || again.Revision != 4 {
		t.Fatalf("again = %+v, %v", again, ok)
	}

	if err := js.DeleteKeyValue(ctx, "routes_releases"); err != nil {
		t.Fatal(err)
	}
	if _, err := gateway.latest(ctx, first); err == nil {
		t.Error("no error without the bucket")
	}
	openStore(t, js, true) // control starts again and seeds it
	next, ok := take(first)
	if !ok || next.Revision != 1 || next.Services[0].Name != "chat" {
		t.Errorf("of the new bucket: %+v, %v", next, ok)
	}
	if cluster, err := gateway.Cluster(ctx); err != nil || !cluster.Releases[0].History.Equal(next.History) {
		t.Errorf("cluster = %+v, %v", cluster, err)
	}
}

func TestFollowerNeverGoesBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		made := time.Now()
		at := func(history time.Time, revision uint64) Release { return Release{History: history, Revision: revision} }
		current := at(made, 5)
		var f follower
		for _, older := range []Release{at(made, 4), at(made.Add(-time.Hour), 9)} {
			if ok, err := f.take(current, older); ok || err != nil {
				t.Errorf("a replica that lags behind: %v, %v", ok, err)
			}
		}
		time.Sleep(staleAfter)
		if ok, err := f.take(current, at(made, 4)); ok || !errors.Is(err, errOlder) {
			t.Errorf("still behind: %v, %v", ok, err)
		}
		if ok, err := f.take(current, current); ok || err != nil {
			t.Errorf("caught up: %v, %v", ok, err)
		}
		if ok, err := f.take(current, at(made, 4)); ok || err != nil {
			t.Errorf("behind once more: %v, %v", ok, err)
		}
		for _, later := range []Release{at(made, 6), at(made.Add(time.Hour), 1)} {
			if ok, err := f.take(current, later); !ok || err != nil {
				t.Errorf("a later release: %v, %v", ok, err)
			}
		}
	})
}

// memoryKV is a bucket with one key, on the clock of a synctest bubble.
type memoryKV struct {
	jetstream.KeyValue
	mu       sync.Mutex
	value    []byte
	revision uint64
}

type memoryEntry struct {
	jetstream.KeyValueEntry
	value    []byte
	revision uint64
}

func (e memoryEntry) Value() []byte    { return e.value }
func (e memoryEntry) Revision() uint64 { return e.revision }

func (kv *memoryKV) Get(context.Context, string) (jetstream.KeyValueEntry, error) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if kv.value == nil {
		return nil, jetstream.ErrKeyNotFound
	}
	return memoryEntry{value: kv.value, revision: kv.revision}, nil
}

func (kv *memoryKV) write(value []byte, refused error, ok func() bool) (uint64, error) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if !ok() {
		return 0, refused
	}
	kv.value, kv.revision = value, kv.revision+1
	return kv.revision, nil
}

func (kv *memoryKV) Create(_ context.Context, _ string, value []byte, _ ...jetstream.KVCreateOpt) (uint64, error) {
	return kv.write(value, jetstream.ErrKeyExists, func() bool { return kv.value == nil })
}

func (kv *memoryKV) Update(_ context.Context, _ string, value []byte, revision uint64) (uint64, error) {
	return kv.write(value, jetstream.ErrKeyRevisionMismatch, func() bool { return kv.revision == revision })
}

func (kv *memoryKV) Put(_ context.Context, _ string, value []byte) (uint64, error) {
	return kv.write(value, nil, func() bool { return true })
}

func TestLease(t *testing.T) {
	west := Node{Node: "west"}
	claim := func(t *testing.T, kv jetstream.KeyValue, owner string) (*lease, time.Duration, error) {
		l := &lease{nodes: kv, key: "k", owner: owner}
		start := time.Now()
		err := l.claim(t.Context(), west, quiet)
		return l, time.Since(start), err
	}
	beat := func(l *lease) error { return l.renew(context.Background(), heartbeat{Node: west}) }
	bubble := func(name string, f func(t *testing.T, kv *memoryKV)) {
		t.Run(name, func(t *testing.T) { synctest.Test(t, func(t *testing.T) { f(t, &memoryKV{}) }) })
	}

	bubble("a live owner keeps its name", func(t *testing.T, kv *memoryKV) {
		first, took, err := claim(t, kv, "a")
		if err != nil || took > time.Second {
			t.Fatalf("a free name: %v after %s", err, took)
		}
		stop := make(chan struct{})
		done := make(chan error, 1)
		go func() {
			for {
				select {
				case <-stop:
					done <- nil
					return
				case <-time.After(time.Second):
				}
				if err := beat(first); err != nil {
					done <- err
					return
				}
			}
		}()
		if _, took, err := claim(t, kv, "b"); !errors.Is(err, errNameTaken) || took > 5*time.Second {
			t.Errorf("a second process: %v after %s", err, took)
		}
		close(stop)
		if err := <-done; err != nil {
			t.Errorf("the owner: %v", err)
		}
	})
	bubble("a clean stop frees it at once", func(t *testing.T, kv *memoryKV) {
		first, _, _ := claim(t, kv, "a")
		if err := first.renew(t.Context(), heartbeat{Node: west, Released: true}); err != nil {
			t.Fatal(err)
		}
		if _, took, err := claim(t, kv, "b"); err != nil || took > time.Second {
			t.Errorf("%v after %s", err, took)
		}
	})
	bubble("a crash frees it after the lease", func(t *testing.T, kv *memoryKV) {
		first, _, _ := claim(t, kv, "a")
		second, took, err := claim(t, kv, "b")
		if err != nil || took < leaseTTL || took > leaseTTL+time.Second {
			t.Errorf("%v after %s", err, took)
		}
		// One that only seemed to have crashed stops once it notices.
		if err := beat(first); !errors.Is(err, errNameTaken) {
			t.Errorf("the owner before: %v", err)
		}
		if err := beat(second); err != nil {
			t.Error(err)
		}
	})
	bubble("a gateway from before leases", func(t *testing.T, kv *memoryKV) {
		data, _ := json.Marshal(west)
		stop := make(chan struct{})
		go func() {
			for {
				_, _ = kv.Put(context.Background(), "k", data)
				select {
				case <-stop:
					return
				case <-time.After(time.Second):
				}
			}
		}()
		time.Sleep(time.Millisecond)
		if _, _, err := claim(t, kv, "b"); !errors.Is(err, errNameTaken) {
			t.Errorf("while it runs: %v", err)
		}
		close(stop)
		time.Sleep(2 * time.Second)
		if _, _, err := claim(t, kv, "b"); err != nil {
			t.Errorf("after it: %v", err)
		}
	})
	bubble("an acknowledgement is lost", func(t *testing.T, kv *memoryKV) {
		l, _, _ := claim(t, kv, "a")
		l.revision--
		if err := beat(l); err != nil {
			t.Error(err)
		}
	})
	bubble("the bucket is made anew", func(t *testing.T, kv *memoryKV) {
		l, _, _ := claim(t, kv, "a")
		_ = beat(l)
		kv.value, kv.revision = nil, 0
		if err := beat(l); err != nil {
			t.Error(err)
		}
	})
	bubble("a replica lags behind", func(t *testing.T, kv *memoryKV) {
		_, _, _ = claim(t, kv, "before")
		l, _, _ := claim(t, kv, "a")
		old, _ := json.Marshal(heartbeat{Node: west, Owner: "before"})
		l.nodes = &memoryKV{value: old, revision: kv.revision - 1}
		if err := beat(l); !errors.Is(err, errRaced) {
			t.Errorf("at once: %v", err)
		}
		time.Sleep(leaseTTL)
		if err := beat(l); !errors.Is(err, errNameTaken) {
			t.Errorf("for as long as the lease: %v", err)
		}
	})
}

// Credentials that may only write heartbeats, as the README had them, go on.
func TestClaimWithoutPermission(t *testing.T) {
	const denied = "$JS.API.DIRECT.GET.KV_routes_nodes.>"
	url := startNATS(t, server.Options{Users: []*server.User{
		{Username: "control", Password: "x"},
		{Username: "gateway", Password: "x", Permissions: &server.Permissions{Publish: &server.SubjectPermission{Deny: []string{denied}}}},
	}})
	_, js := connect(t, url, nats.UserInfo("control", "x"))
	control := openStore(t, js, true)
	nc, js := connect(t, url, nats.UserInfo("gateway", "x"))
	var log strings.Builder
	g := testGateway(openStore(t, js, false), "west", slog.New(slog.NewTextHandler(&log, nil)))
	if err := g.Claim(t.Context(), nc); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(log.String(), "$JS.API.DIRECT.GET.KV_routes_nodes.$KV.routes_nodes."+nodeKey("west")) {
		t.Errorf("log = %s", log.String())
	}
	if err := g.lease.renew(t.Context(), heartbeat{Node: Node{Node: "west"}}); err != nil {
		t.Fatal(err)
	}
	if c, err := control.Cluster(t.Context()); err != nil || len(c.Nodes) != 1 || !c.Nodes[0].Online {
		t.Errorf("cluster = %+v, %v", c, err)
	}
}

// The audit log keeps more than the 64 records that a KV key can, and those
// from before it.
func TestAuditLog(t *testing.T) {
	_, js := connect(t, startNATS(t, server.Options{}))
	ctx := t.Context()
	s := openStore(t, js, true)
	if page, err := s.Audit(ctx, 0, 10); err != nil || page.Events == nil || len(page.Events) != 0 {
		t.Fatalf("empty: %+v, %v", page, err)
	}
	old, err := js.KeyValue(ctx, "routes_audit")
	if err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		data, _ := json.Marshal(Event{Action: fmt.Sprintf("old-%d", i)})
		if _, err := old.Put(ctx, key, data); err != nil {
			t.Fatal(err)
		}
	}
	const n = 150
	for i := range n {
		if err := s.Record(ctx, Event{Action: fmt.Sprintf("new-%d", i)}); err != nil {
			t.Fatal(err)
		}
	}
	s = openStore(t, js, true) // keeps them over a restart
	var got []string
	var before uint64
	for pages := 0; ; pages++ {
		page, err := s.Audit(ctx, before, 60)
		if err != nil || pages > 3 {
			t.Fatalf("page %d: %v", pages, err)
		}
		for _, e := range page.Events {
			if e.At.IsZero() {
				t.Errorf("%s has no time", e.Action)
			}
			got = append(got, e.Action)
		}
		if before = page.Next; before == 0 {
			break
		}
	}
	if len(got) != n+3 || got[0] != "new-149" || got[n-1] != "new-0" || got[n] != "old-2" || got[n+2] != "old-0" {
		t.Errorf("%d records: %v", len(got), got)
	}
	// The retention follows the configuration.
	cfg := testConfig()
	cfg.Admin.AuditRetention = 48 * time.Hour
	if _, err := Open(ctx, js, cfg, true, quiet); err != nil {
		t.Fatal(err)
	}
	stream, err := js.Stream(ctx, "routes_audit_log")
	if err != nil {
		t.Fatal(err)
	}
	if c := stream.CachedInfo().Config; c.MaxAge != 48*time.Hour || c.MaxBytes != maxAuditBytes || stream.CachedInfo().State.Msgs != n {
		t.Errorf("stream = %+v", stream.CachedInfo())
	}
}

// Control with credentials that may not make the stream audits as before.
func TestAuditWithoutPermission(t *testing.T) {
	url := startNATS(t, server.Options{Users: []*server.User{{Username: "control", Password: "x",
		Permissions: &server.Permissions{Publish: &server.SubjectPermission{Deny: []string{"$JS.API.STREAM.*.routes_audit_log"}}}}}})
	_, js := connect(t, url, nats.UserInfo("control", "x"))
	s := openStore(t, js, true)
	if err := s.Record(t.Context(), Event{Action: "publish"}); err != nil {
		t.Fatal(err)
	}
	if page, err := s.Audit(t.Context(), 0, 10); err != nil || len(page.Events) != 1 || page.Events[0].Action != "publish" {
		t.Errorf("audit = %+v, %v", page, err)
	}
}
