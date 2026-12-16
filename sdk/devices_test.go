package pier

import (
	"context"
	"testing"
	"time"

	"github.com/luminyra/moor"
	moornats "github.com/luminyra/moor/nats"
	pierapi "github.com/luminyra/pier/api"
	"github.com/nats-io/nats-server/v2/server"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func startNATS(t *testing.T, js bool) *natsgo.Conn {
	t.Helper()
	opts := &server.Options{Host: "127.0.0.1", Port: -1, JetStream: js, NoLog: true, NoSigs: true}
	if js {
		opts.StoreDir = t.TempDir()
	}
	ns, err := server.NewServer(opts)
	if err != nil {
		t.Fatal(err)
	}
	go ns.Start()
	if !ns.ReadyForConnections(10 * time.Second) {
		t.Fatal("nats not ready")
	}
	t.Cleanup(ns.Shutdown)
	nc, err := natsgo.Connect(ns.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	return nc
}

func TestDevices(t *testing.T) {
	ctx := t.Context()
	nc := startNATS(t, true)
	inbox := make(chan *natsgo.Msg, 4)
	sub, err := nc.ChanSubscribe(pierapi.DefaultPushPrefix+".node-1", inbox)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()

	// pier's node registers the routes of its connections.
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	node, err := moornats.NewLocator(ctx, moornats.Config{JetStream: js, Bucket: pierapi.DefaultRoutesBucket})
	if err != nil {
		t.Fatal(err)
	}
	route := moor.Route{User: pierapi.UserKey("shop", "ada"), Device: "phone", Platform: "ios", Session: "s1", Node: "node-1", Since: time.Now(), Background: true}
	if err := node.Register(ctx, time.Minute, route); err != nil {
		t.Fatal(err)
	}

	d, err := New(Config{Conn: nc})
	if err != nil {
		t.Fatal(err)
	}
	routes, err := d.Lookup(ctx, "shop", "ada")
	if err != nil || len(routes) != 1 || routes[0].Session != "s1" {
		t.Fatalf("lookup %+v, %v", routes, err)
	}
	if Foreground(routes) {
		t.Fatal("foreground: the only route is in the background")
	}
	if !Foreground([]moor.Route{{}, {Background: true}}) {
		t.Fatal("foreground: one route is in the foreground")
	}
	if other, err := d.Lookup(ctx, "blog", "ada"); err != nil || len(other) != 0 {
		t.Fatalf("another app's lookup %+v, %v", other, err)
	}

	if err := d.Push(ctx, pierapi.Command(16, 1), []byte("hi"), User("shop", "ada")); err != nil {
		t.Fatal(err)
	}
	receive(t, inbox)
	if err := d.Kick(ctx, pierapi.ReasonSessionEnded, "bye", User("shop", "ada")); err != nil {
		t.Fatal(err)
	}
	receive(t, inbox)
	// Nobody of another app is reached.
	if err := d.Push(ctx, 1, nil, User("blog", "ada")); err != nil {
		t.Fatal(err)
	}
	select {
	case m := <-inbox:
		t.Fatalf("pushed to another app: %q", m.Data)
	case <-time.After(100 * time.Millisecond):
	}
	if l, err := d.Locator(ctx); err != nil || l == nil {
		t.Fatalf("locator %v, %v", l, err)
	}
}

func receive(t *testing.T, inbox chan *natsgo.Msg) {
	t.Helper()
	select {
	case <-inbox:
	case <-time.After(5 * time.Second):
		t.Fatal("nothing reached the node's inbox")
	}
}

func TestBindRetry(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	nc := startNATS(t, false) // no JetStream: the bucket cannot be made
	d, err := New(Config{Conn: nc, Retry: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	d.now = func() time.Time { return now }
	if err := d.Push(ctx, 1, nil, User("shop", "ada")); err == nil {
		t.Fatal("push without JetStream: want an error")
	}
	first := d.err
	if _, err := d.Lookup(ctx, "shop", "ada"); err != first {
		t.Fatalf("within Retry: want the same error, got %v", err)
	}
	if err := d.Kick(ctx, 0, "", User("shop", "ada")); err != first {
		t.Fatalf("kick within Retry: %v", err)
	}
	if _, err := d.Locator(ctx); err != first {
		t.Fatalf("locator within Retry: %v", err)
	}
	now = now.Add(time.Minute)
	if _, err := d.Router(ctx); err == nil || err == first {
		t.Fatalf("after Retry: want a new attempt, got %v", err)
	}
	if _, err := New(Config{}); err == nil {
		t.Fatal("no Conn: want an error")
	}
}
