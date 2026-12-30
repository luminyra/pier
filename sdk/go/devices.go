// Package pier is the Go SDK of pier for backends: it pushes frames to a
// user's connected devices, closes their connections and looks them up,
// over the NATS cluster that pier's nodes share, whichever node holds them.
//
// It wraps what every backend otherwise assembles by hand, a moor.Router
// over pier's route bucket and node inboxes, and binds it when first used,
// so a backend may start before NATS or pier does. It only reads the
// bucket, which pier's nodes create: a backend never changes its replicas
// and needs no permission to manage its stream. Import it as
//
//	pier "github.com/luminyra/pier/sdk/go"
//
// and the contract, with the defaults and UserKey, as
//
//	pierapi "github.com/luminyra/pier/api"
package pier

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	dovenats "github.com/luminyra/dove/nats"
	"github.com/luminyra/moor"
	moornats "github.com/luminyra/moor/nats"
	pierapi "github.com/luminyra/pier/api"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// Config configures Devices. Set PushPrefix and RoutesBucket to pier's
// nats.push_prefix and routes.bucket when they are not the defaults.
type Config struct {
	// Conn is a connection to pier's NATS cluster, such as one of
	// dove/nats.Connect. Required; the caller closes it.
	Conn *natsgo.Conn
	// PushPrefix comes before a node's ID in its inbox; empty means
	// pierapi.DefaultPushPrefix.
	PushPrefix string
	// RoutesBucket is the key-value bucket of the routes; empty means
	// pierapi.DefaultRoutesBucket.
	RoutesBucket string
	// Retry is how long a failure to bind the router is returned before
	// binding is tried again; zero means five seconds.
	Retry time.Duration
}

// Devices reaches the devices that users keep connected to pier. It is safe
// for concurrent use.
type Devices struct {
	cfg  Config
	now  func() time.Time
	bind func(context.Context) (*moornats.Locator, *moor.Router, error)

	mu      sync.Mutex
	router  *moor.Router
	locator *moornats.Locator
	err     error
	failed  time.Time
	binding *bindCall // the bind in flight, if any
}

// bindCall is a bind that callers wait for.
type bindCall struct {
	done chan struct{}
	err  error
}

// bindTimeout bounds a bind, which runs apart from the context of the call
// that started it.
const bindTimeout = 10 * time.Second

// New returns Devices on cfg.Conn. It does not touch NATS: the router is
// bound by the first call that needs it.
func New(cfg Config) (*Devices, error) {
	if cfg.Conn == nil {
		return nil, errors.New("pier: Conn is required")
	}
	cfg.PushPrefix = cmp.Or(cfg.PushPrefix, pierapi.DefaultPushPrefix)
	cfg.RoutesBucket = cmp.Or(cfg.RoutesBucket, pierapi.DefaultRoutesBucket)
	cfg.Retry = cmp.Or(cfg.Retry, 5*time.Second)
	d := &Devices{cfg: cfg, now: time.Now}
	d.bind = d.bindNATS
	return d, nil
}

// User returns the target of every connection of user in app, keyed as pier
// keys them. Set Device, Session, Platforms or Except on it to narrow it.
func User(app, user string) moor.Target {
	return moor.Target{User: pierapi.UserKey(app, user)}
}

// Push sends a Push frame of command and payload to the connections that
// the targets select. It returns once the frame is handed to NATS: delivery
// is at most once, and a device that is not connected gets nothing.
func (d *Devices) Push(ctx context.Context, command uint32, payload []byte, targets ...moor.Target) error {
	r, err := d.Router(ctx)
	if err != nil {
		return err
	}
	return r.Deliver(ctx, moor.Frame{Kind: moor.KindPush, Command: command, Payload: payload}, targets...)
}

// Kick closes the connections that the targets select with reason and
// text, such as pierapi.ReasonSessionEnded.
func (d *Devices) Kick(ctx context.Context, reason uint16, text string, targets ...moor.Target) error {
	r, err := d.Router(ctx)
	if err != nil {
		return err
	}
	return r.Kick(ctx, moor.Reason(reason), text, targets...)
}

// Lookup returns the routes of user's connections in app: on which node,
// from which device and platform, and whether its app is in the background.
func (d *Devices) Lookup(ctx context.Context, app, user string) ([]moor.Route, error) {
	locator, _, err := d.bound(ctx)
	if err != nil {
		return nil, err
	}
	return locator.Lookup(ctx, pierapi.UserKey(app, user))
}

// Foreground reports whether any of routes is in the foreground. When none
// is, a frame reaches nobody who looks: send an offline notification too.
func Foreground(routes []moor.Route) bool {
	for _, r := range routes {
		if !r.Background {
			return true
		}
	}
	return false
}

// Router returns the bound router, binding it first. After a failure it
// returns that failure for Config.Retry before it tries again.
//
// One bind runs at a time, apart from the callers' contexts and within ten
// seconds; a caller whose context ends stops waiting for it without failing
// the others.
func (d *Devices) Router(ctx context.Context) (*moor.Router, error) {
	_, router, err := d.bound(ctx)
	return router, err
}

// Locator returns the bound locator, binding it first, for
// Locator.Watch and Router.DeliverRoutes. It only reads the route bucket:
// Register and Unregister are pier's.
func (d *Devices) Locator(ctx context.Context) (*moornats.Locator, error) {
	locator, _, err := d.bound(ctx)
	return locator, err
}

func (d *Devices) bound(ctx context.Context) (*moornats.Locator, *moor.Router, error) {
	d.mu.Lock()
	if d.router != nil {
		defer d.mu.Unlock()
		return d.locator, d.router, nil
	}
	if d.err != nil && d.now().Sub(d.failed) < d.cfg.Retry {
		defer d.mu.Unlock()
		return nil, nil, d.err
	}
	call := d.binding
	if call == nil {
		call = &bindCall{done: make(chan struct{})}
		d.binding = call
		go d.run(context.WithoutCancel(ctx), call)
	}
	d.mu.Unlock()
	select {
	case <-call.done:
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	}
	if call.err != nil {
		return nil, nil, call.err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.locator, d.router, nil
}

// run binds and records the outcome for the callers of call.
func (d *Devices) run(ctx context.Context, call *bindCall) {
	ctx, cancel := context.WithTimeout(ctx, bindTimeout)
	defer cancel()
	locator, router, err := d.bind(ctx)
	d.mu.Lock()
	if err != nil {
		d.err, d.failed = fmt.Errorf("pier: bind router: %w", err), d.now()
		call.err = d.err
	} else {
		d.locator, d.router, d.err = locator, router, nil
	}
	d.binding = nil
	d.mu.Unlock()
	close(call.done)
}

// bindNATS opens pier's route bucket, which pier's nodes create, without
// creating or changing it, and the node inboxes.
func (d *Devices) bindNATS(ctx context.Context) (*moornats.Locator, *moor.Router, error) {
	js, err := jetstream.New(d.cfg.Conn)
	if err != nil {
		return nil, nil, err
	}
	locator, err := moornats.OpenLocator(ctx, moornats.Config{JetStream: js, Bucket: d.cfg.RoutesBucket})
	if err != nil {
		return nil, nil, err
	}
	direct, err := dovenats.NewDirect(dovenats.DirectConfig{Conn: d.cfg.Conn, Prefix: d.cfg.PushPrefix})
	if err != nil {
		return nil, nil, err
	}
	return locator, &moor.Router{Locator: locator, Publisher: direct}, nil
}
