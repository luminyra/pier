package control

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/luminyra/conf"
	"github.com/luminyra/moor"
	"github.com/luminyra/pier/internal/admission"
	"github.com/luminyra/pier/internal/config"
	"github.com/nats-io/nats.go"
)

// Gateway combines srv's lifecycle readiness with the persistent drain
// intent. Neither resuming nor a late poll can undo a shutdown.
type Gateway struct {
	*admission.Front
	store    *Store
	devices  registry
	requests atomic.Uint64
	apply    func(*config.Config) error
	signing  func() bool
	logger   *slog.Logger
	version  string
	lease    *lease
	follower follower

	mu              sync.Mutex
	ready, draining bool
	current         Release
	local, actual   *config.Config
}

func Manage(ctx context.Context, s *Store, f *admission.Front, cfg *config.Config, version string, apply func(*config.Config) error, signing func() bool, logger *slog.Logger) (*Gateway, error) {
	g := &Gateway{Front: f, store: s, local: cfg, apply: apply, signing: signing, logger: logger, version: version,
		lease: &lease{nodes: s.nodes, key: nodeKey(f.Node), owner: rand.Text()}}
	g.SetReady(false)
	if err := g.refresh(ctx); err != nil {
		return nil, err
	}
	handle, observe := f.Handler, f.Observe
	f.Handler = func(ctx context.Context, r *moor.Request) error {
		g.requests.Add(1)
		return handle(ctx, r)
	}
	f.Observe = func(e moor.Event) {
		g.devices.observe(e)
		observe(e)
	}
	return g, nil
}

func (g *Gateway) SetReady(ready bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.ready = ready
	g.Server.SetReady(ready && !g.draining)
}

func (g *Gateway) Check(context.Context) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.draining {
		return errors.New("gateway draining")
	}
	return nil
}

func (g *Gateway) Config() *config.Config {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.actual
}

func (g *Gateway) install(local *config.Config, r Release) error {
	cfg, err := r.Merge(local)
	if err != nil {
		return err
	}
	if err = g.apply(cfg); err != nil {
		return err
	}
	g.local, g.current, g.actual = local, r, cfg
	return nil
}

func (g *Gateway) Reload(local *config.Config) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.install(local, g.current)
}

func (g *Gateway) refresh(ctx context.Context) error {
	drain, err := g.store.desired(ctx, nodeKey(g.Node))
	if err != nil {
		return err
	}
	g.mu.Lock()
	g.draining = drain
	g.Server.SetReady(g.ready && !drain)
	current := g.current
	g.mu.Unlock()

	r, err := g.store.latest(ctx, current)
	if err != nil {
		return err
	}
	if take, err := g.follower.take(current, r); !take {
		return err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.install(g.local, r)
}

func (g *Gateway) report(err error) Node {
	g.mu.Lock()
	defer g.mu.Unlock()
	stats := g.Stats()
	n := Node{Node: g.Node, Version: g.version, Revision: g.current.Revision, History: g.current.History, AppliedDrain: g.draining,
		Ready: g.ready && !g.draining, Connections: stats.Connections, Pending: stats.Pending,
		Admission: g.Admission(), Requests: g.requests.Load(), IdentitySigning: g.signing()}
	if err != nil {
		n.Error = "synchronization failed"
	}
	return n
}

// Claim takes the node's name for this process, before it takes connections
// or reads events under that name. It waits for the lease of a process that
// crashed to end, and fails when another one lives. Credentials from before
// there were leases may not read the node's entry: then the name goes
// unguarded, as it did.
func (g *Gateway) Claim(ctx context.Context, nc *nats.Conn) error {
	err := g.lease.claim(ctx, g.report(nil), g.logger)
	if err == nil || ctx.Err() != nil || !errors.Is(err, context.DeadlineExceeded) || !errors.Is(nc.LastError(), nats.ErrPermissionViolation) {
		return err
	}
	g.logger.Error("the NATS credentials may not read this node's heartbeat, so that a second gateway of the same name goes unnoticed; let them publish to the subject",
		slog.String("subject", "$JS.API.DIRECT.GET.KV_"+g.store.nodes.Bucket()+".$KV."+g.store.nodes.Bucket()+"."+g.lease.key))
	g.lease.unfenced = true
	return nil
}

// Release gives the name back, so that the next process has it at once.
func (g *Gateway) Release(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := g.lease.renew(ctx, heartbeat{Node: g.report(nil), Released: true}); err != nil {
		g.logger.Warn("node name not released; it is free again once its lease ends", slog.Duration("in", leaseTTL), slog.Any("error", err))
	}
}

// Overridden returns the settings of local that the published release decides
// otherwise.
func (g *Gateway) Overridden(local *config.Config) []string {
	actual := g.Config()
	var names []string
	if len(local.Services) > 0 && !slices.Equal(local.Services, actual.Services) {
		names = append(names, "services")
	}
	defaults, err := conf.Load[config.Limits]()
	if err == nil && local.Limits != defaults && local.Limits != actual.Limits {
		names = append(names, "limits")
	}
	return names
}

func (g *Gateway) Run(ctx context.Context, nc *nats.Conn) error {
	sub, err := nc.Subscribe(subject(g.Config().Routes.Bucket, g.Node), g.command)
	if err != nil {
		return err
	}
	defer sub.Unsubscribe()
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		poll, cancel := context.WithTimeout(ctx, 2*time.Second)
		err := g.refresh(poll)
		cancel()
		n := g.report(err)
		if err != nil && ctx.Err() == nil {
			g.logger.Warn("gateway synchronization failed; keeping the last applied policy", slog.Any("error", err))
		}
		if n.AppliedDrain {
			g.devices.drain(g.Server, cmp.Or(g.DrainRate, 100))
		}
		send, stop := context.WithTimeout(ctx, 2*time.Second)
		err = g.lease.renew(send, heartbeat{Node: n})
		stop()
		if errors.Is(err, errNameTaken) {
			return err
		}
		if err != nil && ctx.Err() == nil {
			g.logger.Warn("gateway heartbeat failed", slog.Any("error", err))
		}
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
	}
}
