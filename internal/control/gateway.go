package control

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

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

	mu              sync.Mutex
	ready, draining bool
	current         Release
	local, actual   *config.Config
}

func Manage(ctx context.Context, s *Store, f *admission.Front, cfg *config.Config, version string, apply func(*config.Config) error, signing func() bool, logger *slog.Logger) (*Gateway, error) {
	g := &Gateway{Front: f, store: s, local: cfg, apply: apply, signing: signing, logger: logger, version: version}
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
	rev := g.current.Revision
	g.mu.Unlock()

	e, err := g.store.releases.Get(ctx, key)
	if err != nil || e.Revision() <= rev {
		return err
	}
	r, err := release(e)
	if err != nil {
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
	n := Node{Node: g.Node, Version: g.version, Revision: g.current.Revision, AppliedDrain: g.draining,
		Ready: g.ready && !g.draining, Connections: stats.Connections, Pending: stats.Pending,
		Admission: g.Admission(), Requests: g.requests.Load(), IdentitySigning: g.signing()}
	if err != nil {
		n.Error = "synchronization failed"
	}
	return n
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
		err = g.store.heartbeat(send, n)
		stop()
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
