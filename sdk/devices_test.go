package pier

import (
	"context"
	"errors"
	"sync/atomic"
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
	defer func() { _ = sub.Unsubscribe() }()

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
	if _, err := d.Lookup(ctx, "shop", "ada"); !errors.Is(err, first) {
		t.Fatalf("within Retry: want the same error, got %v", err)
	}
	if err := d.Kick(ctx, 0, "", User("shop", "ada")); !errors.Is(err, first) {
		t.Fatalf("kick within Retry: %v", err)
	}
	if _, err := d.Locator(ctx); !errors.Is(err, first) {
		t.Fatalf("locator within Retry: %v", err)
	}
	now = now.Add(time.Minute)
	if _, err := d.Router(ctx); err == nil || errors.Is(err, first) {
		t.Fatalf("after Retry: want a new attempt, got %v", err)
	}
	if _, err := New(Config{}); err == nil {
		t.Fatal("no Conn: want an error")
	}
}

// The SDK opens pier's bucket as it is: it neither creates a missing one
// nor resets the settings that pier's nodes chose.
func TestBindLeavesBucket(t *testing.T) {
	ctx := t.Context()
	nc := startNATS(t, true)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	d, err := New(Config{Conn: nc, Retry: time.Nanosecond})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.Lookup(ctx, "shop", "ada"); !errors.Is(err, jetstream.ErrBucketNotFound) {
		t.Fatalf("before pier: %v", err)
	}
	if _, err := js.KeyValue(ctx, pierapi.DefaultRoutesBucket); !errors.Is(err, jetstream.ErrBucketNotFound) {
		t.Fatalf("the SDK created the bucket: %v", err)
	}
	if _, err := moornats.NewLocator(ctx, moornats.Config{JetStream: js, Bucket: pierapi.DefaultRoutesBucket, MarkerTTL: time.Minute}); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Lookup(ctx, "shop", "ada"); err != nil {
		t.Fatal(err)
	}
	kv, err := js.KeyValue(ctx, pierapi.DefaultRoutesBucket)
	if err != nil {
		t.Fatal(err)
	}
	status, err := kv.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if ttl := status.(*jetstream.KeyValueBucketStatus).StreamInfo().Config.SubjectDeleteMarkerTTL; ttl != time.Minute {
		t.Fatalf("marker TTL %v: the SDK updated the bucket", ttl)
	}
}

// A caller whose context ends neither holds up the others nor fails the
// bind, which runs once for all of them.
func TestBindApartFromCallers(t *testing.T) {
	d, err := New(Config{Conn: &natsgo.Conn{}})
	if err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	var binds atomic.Int32
	bindErr := make(chan error, 1)
	d.bind = func(ctx context.Context) (*moornats.Locator, *moor.Router, error) {
		binds.Add(1)
		<-release
		bindErr <- ctx.Err()
		return &moornats.Locator{}, &moor.Router{}, nil
	}
	first, cancelFirst := context.WithCancel(t.Context())
	firstDone := make(chan error, 1)
	go func() {
		_, err := d.Router(first)
		firstDone <- err
	}()
	for binds.Load() == 0 {
		time.Sleep(time.Millisecond)
	}
	// A second caller waits on the same bind and leaves when its own
	// context ends.
	second, cancelSecond := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancelSecond()
	if _, err := d.Router(second); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second caller: %v", err)
	}
	cancelFirst()
	if err := <-firstDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("first caller: %v", err)
	}
	close(release)
	if err := <-bindErr; err != nil {
		t.Fatalf("the bind saw the first caller's cancellation: %v", err)
	}
	r, err := d.Router(t.Context())
	if err != nil || r == nil {
		t.Fatalf("after the bind: %v %v", r, err)
	}
	if n := binds.Load(); n != 1 {
		t.Fatalf("%d binds", n)
	}
}
