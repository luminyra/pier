// Package pier is the Go SDK of pier for backends: it pushes frames to a
// user's connected devices, closes their connections and looks them up,
// over the NATS cluster that pier's nodes share, whichever node holds them.
//
// It wraps what every backend otherwise assembles by hand, a moor.Router
// over pier's route bucket and node inboxes, and binds it when first used,
// so a backend may start before NATS or pier does. Import it as
//
//	pier "github.com/luminyra/pier/sdk"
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
	cfg Config
	now func() time.Time

	mu      sync.Mutex
	router  *moor.Router
	locator *moornats.Locator
	err     error
	failed  time.Time
}

// New returns Devices on cfg.Conn. It does not touch NATS: the router is
// bound by the first call that needs it.
func New(cfg Config) (*Devices, error) {
	if cfg.Conn == nil {
		return nil, errors.New("pier: Conn is required")
	}
	cfg.PushPrefix = cmp.Or(cfg.PushPrefix, pierapi.DefaultPushPrefix)
	cfg.RoutesBucket = cmp.Or(cfg.RoutesBucket, pierapi.DefaultRoutesBucket)
	cfg.Retry = cmp.Or(cfg.Retry, 5*time.Second)
	return &Devices{cfg: cfg, now: time.Now}, nil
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
	if _, err := d.Router(ctx); err != nil {
		return nil, err
	}
	return d.locator.Lookup(ctx, pierapi.UserKey(app, user))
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
func (d *Devices) Router(ctx context.Context) (*moor.Router, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.router != nil {
		return d.router, nil
	}
	if d.err != nil && d.now().Sub(d.failed) < d.cfg.Retry {
		return nil, d.err
	}
	locator, router, err := d.bind(ctx)
	if err != nil {
		d.err, d.failed = fmt.Errorf("pier: bind router: %w", err), d.now()
		return nil, d.err
	}
	d.locator, d.router, d.err = locator, router, nil
	return router, nil
}

// Locator returns the bound locator, binding it first, for
// Locator.Watch and Router.DeliverRoutes.
func (d *Devices) Locator(ctx context.Context) (*moornats.Locator, error) {
	if _, err := d.Router(ctx); err != nil {
		return nil, err
	}
	return d.locator, nil
}

func (d *Devices) bind(ctx context.Context) (*moornats.Locator, *moor.Router, error) {
	js, err := jetstream.New(d.cfg.Conn)
	if err != nil {
		return nil, nil, err
	}
	locator, err := moornats.NewLocator(ctx, moornats.Config{JetStream: js, Bucket: d.cfg.RoutesBucket})
	if err != nil {
		return nil, nil, err
	}
	direct, err := dovenats.NewDirect(dovenats.DirectConfig{Conn: d.cfg.Conn, Prefix: d.cfg.PushPrefix})
	if err != nil {
		return nil, nil, err
	}
	return locator, &moor.Router{Locator: locator, Publisher: direct}, nil
}
