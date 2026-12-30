package app

import (
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/luminyra/conf"
	"github.com/luminyra/disc"
	discovery "github.com/luminyra/disc/consul"
	dovenats "github.com/luminyra/dove/nats"
	"github.com/luminyra/ioc"
	"github.com/luminyra/mint"
	"github.com/luminyra/moor"
	moornats "github.com/luminyra/moor/nats"
	"github.com/luminyra/obs/oteldove"
	"github.com/luminyra/obs/telemetry"
	"github.com/luminyra/pier/internal/admission"
	"github.com/luminyra/pier/internal/config"
	"github.com/luminyra/pier/internal/control"
	"github.com/luminyra/pier/internal/gateway"
	"github.com/luminyra/seal/workload"
	"github.com/luminyra/srv"
	ward "github.com/luminyra/ward/sdk/go"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// wiring is what Run hands the container: the parts that exist before it.
type wiring struct {
	options Options
	live    *conf.Live[config.Config]
	// base is the logger before telemetry wraps it: the telemetry reports
	// failed exports to it, so that they are not exported in turn.
	base *slog.Logger
}

// startup is the configuration pier started with. The fields tagged
// reload:"restart" are read from it; the gateway and the webhooks read the
// rest from live.
type startup struct{ *config.Config }

// nodeID is this node's ID.
type nodeID string

// natsConn is the NATS connection, which the container closes after
// everything that uses it.
type natsConn struct{ *natsgo.Conn }

func (c natsConn) Close() error { c.Conn.Close(); return nil }

// listenTLS is the TLS of the client listeners, nil without tls.
type listenTLS struct {
	config       *tls.Config
	certificates *mint.Store
}

// register provides pier's parts. The container builds them as the Service
// needs them and closes them in reverse: the NATS clients before the
// connection, and the connection before the telemetry.
func register(c *ioc.Container, w wiring) {
	c.Supply(w)
	c.Supply(w.live)
	c.Supply(startup{w.live.Get()})
	c.Provide(func(c *ioc.Container) (nodeID, error) {
		return nodeID(c.Need[startup]().NodeID(c.Need[wiring]().options.Lookup, nil)), nil
	})
	c.Provide(func(c *ioc.Container) (*telemetry.Instruments, error) {
		cfg, w := c.Need[startup](), c.Need[wiring]()
		tc := cfg.Telemetry
		// The admin address serves /metrics.
		tc.Prometheus = tc.Prometheus || !cfg.Admin.Disabled
		ins, err := telemetry.Setup(context.Background(), tc,
			telemetry.WithService("pier", w.options.Version), telemetry.WithErrorLogger(w.base))
		if err != nil {
			return nil, fmt.Errorf("telemetry: %w", err)
		}
		return ins, nil
	})
	// With telemetry.otlp_logs, records also go to the collector.
	c.Provide(func(c *ioc.Container) (*slog.Logger, error) {
		logger := slog.New(c.Need[*telemetry.Instruments]().LogHandler(c.Need[wiring]().base.Handler()))
		slog.SetDefault(logger)
		return logger.With(slog.String("node", string(c.Need[nodeID]()))), nil
	})
	c.Provide(func(c *ioc.Container) (*workload.Identity, error) {
		id, err := workload.New(c.Need[startup]().Identity, "pier", c.Need[*slog.Logger]())
		if err != nil {
			return nil, srv.UsageError(fmt.Errorf("identity: %w", err))
		}
		return id, nil
	})
	c.Provide(func(c *ioc.Container) (*ward.Verifier, error) {
		v, err := newVerifier(c.Need[startup]().Auth, c.Need[*workload.Identity]())
		if err != nil {
			return nil, srv.UsageError(fmt.Errorf("auth: %w", err))
		}
		return v, nil
	})
	c.Provide(func(c *ioc.Container) (listenTLS, error) {
		cfg, id := c.Need[startup]().TLS, c.Need[*workload.Identity]()
		if id != nil {
			if cfg != nil {
				return listenTLS{}, srv.UsageError(errors.New("tls and identity: set one of them"))
			}
			return listenTLS{config: http1Only(id.ServerTLS())}, nil
		}
		if cfg == nil {
			return listenTLS{}, nil
		}
		files := *cfg
		files.Logger = c.Need[*slog.Logger]()
		certificates, err := mint.New(files)
		if err != nil {
			return listenTLS{}, srv.UsageError(fmt.Errorf("tls: %w", err))
		}
		// WebSocket upgrades need HTTP/1.1.
		config, err := mint.ServerTLS(mint.ServerOptions{Certificates: certificates, Base: &tls.Config{NextProtos: []string{"http/1.1"}}})
		if err != nil {
			return listenTLS{}, srv.UsageError(fmt.Errorf("tls: %w", err))
		}
		return listenTLS{config: config, certificates: certificates}, nil
	})
	c.Provide(func(c *ioc.Container) (natsConn, error) {
		nc, err := connect(c.Need[startup]().NATS, string(c.Need[nodeID]()), c.Need[*slog.Logger]())
		if err != nil {
			return natsConn{}, fmt.Errorf("nats: %w", err)
		}
		return natsConn{nc}, nil
	})
	c.Provide(func(c *ioc.Container) (jetstream.JetStream, error) {
		js, err := jetstream.New(c.Need[natsConn]().Conn)
		if err != nil {
			return nil, fmt.Errorf("nats: %w", err)
		}
		return js, nil
	})
	c.Provide(func(c *ioc.Container) (*moornats.Locator, error) {
		r := c.Need[startup]().Routes
		locator, err := moornats.NewLocator(context.Background(), moornats.Config{JetStream: c.Need[jetstream.JetStream](), Bucket: r.Bucket, Replicas: r.Replicas})
		if err != nil {
			return nil, fmt.Errorf("routes: %w", err)
		}
		return locator, nil
	})
	c.Provide(func(c *ioc.Container) (*dovenats.Direct, error) {
		direct, err := dovenats.NewDirect(dovenats.DirectConfig{Conn: c.Need[natsConn]().Conn, Prefix: c.Need[startup]().NATS.PushPrefix})
		if err != nil {
			return nil, fmt.Errorf("push: %w", err)
		}
		return direct, nil
	})
	c.Provide(func(c *ioc.Container) (*dovenats.Exchange, error) {
		exchange, err := dovenats.NewExchange(dovenats.ExchangeConfig{Conn: c.Need[natsConn]().Conn, Prefix: c.Need[startup]().NATS.RPCPrefix})
		if err != nil {
			return nil, fmt.Errorf("rpc: %w", err)
		}
		return exchange, nil
	})
	if w.options.mode == "control" {
		c.Provide(newControl)
	} else {
		c.Provide(newService)
	}
}

// newVerifier verifies ward's access tokens, with ward's keys from jwks_url
// when it is set, read with pier's identity when it has one.
func newVerifier(a config.Auth, id *workload.Identity) (*ward.Verifier, error) {
	jwks := a.JWKS
	if id != nil {
		jwks.Client = id.HTTPClient("ward")
	}
	return ward.NewVerifier(ward.VerifierConfig{Issuer: a.Issuer, Apps: a.Apps, JWKSURL: a.JWKSURL, JWKS: jwks, Leeway: a.Leeway})
}

// http1Only offers only HTTP/1.1 by ALPN, which WebSocket upgrades need, on
// every handshake of cfg.
func http1Only(cfg *tls.Config) *tls.Config {
	cfg.NextProtos = []string{"http/1.1"}
	if next := cfg.GetConfigForClient; next != nil {
		cfg.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			c, err := next(hello)
			if c == nil || err != nil {
				return c, err
			}
			c = c.Clone()
			c.NextProtos = []string{"http/1.1"}
			return c, nil
		}
	}
	return cfg
}

// Service is the assembled pier process: the client listeners, the admin
// address, ward's events and webhooks and configuration reloads, run by srv.
type Service struct {
	lifecycle *srv.App
}

// Run serves until ctx ends, then drains and shuts down.
func (s *Service) Run(ctx context.Context) error { return s.lifecycle.Run(ctx) }

func newService(c *ioc.Container) (*Service, error) {
	cfg, w, logger := c.Need[startup](), c.Need[wiring](), c.Need[*slog.Logger]()
	ins, node := c.Need[*telemetry.Instruments](), string(c.Need[nodeID]())
	// What the configuration alone decides fails first, before NATS.
	verifier, listen := c.Need[*ward.Verifier](), c.Need[listenTLS]()
	nc := c.Need[natsConn]().Conn

	ended := &ward.Ended{TTL: cfg.Ward.TokenTTL + cfg.Auth.Leeway}
	server := &moor.Server{
		CheckOrigin:    checkOrigin(cfg.Listen.AllowedOrigins),
		Node:           node,
		Locator:        c.Need[*moornats.Locator](),
		Broker:         c.Need[*dovenats.Direct](),
		RouteTTL:       cfg.Routes.TTL,
		IdleTimeout:    cfg.Connections.IdleTimeout,
		AuthTimeout:    cfg.Connections.AuthTimeout,
		WriteTimeout:   cfg.Connections.WriteTimeout,
		HandlerTimeout: cfg.Connections.HandlerTimeout,
		MaxFrameBytes:  cfg.Connections.MaxFrameBytes,
		QueueSize:      cfg.Connections.QueueSize,
		MaxConcurrency: cfg.Connections.MaxConcurrency,
		DrainRate:      cfg.Drain.Rate,
		DrainHint:      cfg.Drain.Hint,
		ErrorPayload:   gateway.ErrorPayload,
		Logger:         logger,
	}
	metrics := gateway.NewMetrics(ins.MeterProvider(), logger, server.Stats)
	server.Observe = metrics.Observe
	// The listeners are the front's, which counts the connections.
	proxies, _ := admission.ParseProxies(cfg.Listen.TrustedProxies) // validated
	k := cfg.Connections
	front := admission.New(server, admission.Config{
		TCP: cfg.Listen.TCP, WS: cfg.Listen.WS, TLS: listen.config, Proxies: proxies, AuthTimeout: k.AuthTimeout,
		Limits: admission.Limits{Total: k.MaxTotal, Waiting: k.MaxWaiting, WaitingPerSource: k.MaxWaitingPerSource, WaitingPerNetwork: k.MaxWaitingPerNetwork,
			PerSource: k.MaxPerSource, PerNetwork: k.MaxPerNetwork, PerUser: k.MaxPerUser},
		Refused: metrics.Refused, Logger: logger,
	})
	server.Auth = front.Guard(&gateway.Auth{Verifier: verifier, Ended: ended, Apps: cfg.Auth.Apps, QueryParameter: queryParameter(cfg.Auth.QueryParameter)})
	gw := gateway.New(gateway.Options{
		Node: node, Requester: oteldove.Requester(ins, c.Need[*dovenats.Exchange]()), MaxReply: cmp.Or(cfg.Connections.MaxFrameBytes, 64<<10), Metrics: metrics, Logger: logger,
	})
	server.Handler = gw.Handle
	kicks := gateway.NewKicks(routerKicker{server}, cfg.Auth.Apps, metrics, logger)
	kicks.Ended = ended
	webhooks := gateway.NewWebhooks(kicks, logger)

	// The services, limits, identity secret and webhook secrets apply at
	// once; the rest waits for a restart.
	apply := func(cfg *config.Config) error {
		return applyAll(cfg, gw.Prepare, func(cfg *config.Config) (func(), error) { return webhooks.Prepare(cfg.Ward.Webhook) })
	}
	live := w.live
	current := live.Get
	var managed *control.Gateway
	if w.options.mode == "gateway" {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		store, err := control.Open(ctx, c.Need[jetstream.JetStream](), cfg.Config, false, logger)
		if err != nil {
			return nil, fmt.Errorf("control buckets: %w", err)
		}
		managed, err = control.Manage(ctx, store, front, cfg.Config, w.options.Version, apply, gw.IdentitySigning, logger)
		if err != nil {
			return nil, fmt.Errorf("initial policy: %w", err)
		}
		current, apply = managed.Config, managed.Reload
	} else if err := apply(cfg.Config); err != nil {
		return nil, srv.UsageError(err)
	}
	overridden := func(local *config.Config) {
		if managed == nil {
			return
		}
		if names := managed.Overridden(local); len(names) > 0 {
			logger.Warn("the published release decides these settings, not this gateway's own configuration", slog.Any("settings", names))
		}
	}
	overridden(cfg.Config)
	live.OnChange(func(_, next *config.Config) {
		if err := apply(next); err != nil {
			logger.Error("configuration not applied", slog.Any("error", err))
			return
		}
		logger.Info("configuration reloaded", slog.Int("services", len(current().Services)))
		overridden(next)
	})
	live.OnError(func(err error) {
		if errors.Is(err, conf.ErrRestart) {
			logger.Warn("configuration change needs a restart", slog.Any("error", err))
			return
		}
		logger.Error("configuration not reloaded; the previous one stays", slog.Any("error", err))
	})

	life := cfg.Lifecycle
	life.Logger = logger
	_, announcer, err := discovery.Join(cfg.Discovery, "pier", map[string]string{disc.MetaProtocol: "http"}, logger)
	if err != nil {
		return nil, srv.UsageError(fmt.Errorf("discovery: %w", err))
	}
	if announcer != nil && life.WithdrawTimeout == 0 {
		// The announcer withdraws the registration before pier drains,
		// within its own timeout.
		life.WithdrawTimeout = cmp.Or(cfg.Discovery.Announce.Timeout, 5*time.Second)
	}
	service, err := srv.New(life)
	if err != nil {
		return nil, srv.UsageError(err)
	}
	service.Check("nats", func(context.Context) error {
		if !nc.IsConnected() {
			return errors.New("not connected to NATS")
		}
		return nil
	})

	servers := map[string]func() net.Addr{"tcp": front.TCPAddr, "ws": front.WSAddr}
	if !cfg.Admin.Disabled {
		snapshot := status(front, node, w.options.Version, current, gw.IdentitySigning)
		var console http.Handler
		if cfg.Admin.ConsoleApp != "" {
			auth := cfg.Auth
			auth.Apps = []string{cfg.Admin.ConsoleApp}
			v, err := newVerifier(auth, c.Need[*workload.Identity]())
			if err != nil {
				return nil, srv.UsageError(fmt.Errorf("admin console: %w", err))
			}
			console = consoleStatus(v, cfg.Admin, service, snapshot, nc.IsConnected)
		}
		admin := srv.HTTP(cfg.Admin.Address, &http.Server{
			Handler:           adminHandler(service, ins.PrometheusHandler(), cfg.Admin.AllowRemote, snapshot, console),
			ReadHeaderTimeout: readHeaderTimeout,
			IdleTimeout:       idleTimeout,
		})
		servers["admin"] = admin.Addr
		service.Add(srv.Serve("admin", admin))
	}
	if listen.certificates != nil {
		service.Add(srv.Worker("certificates", listen.certificates.Run))
	}
	if id := c.Need[*workload.Identity](); id != nil {
		service.Add(srv.Worker("identity", id.Run))
	}
	var endpoint srv.Endpoint = front
	if managed != nil {
		endpoint = managed
		service.Check("drain", managed.Check)
		// Before anything that goes by the node's name: its heartbeats and
		// commands, its connections, and the consumer of what ward ended.
		service.Add(srv.Hook("node", func(ctx context.Context) error { return managed.Claim(ctx, nc) }, func(ctx context.Context) error { managed.Release(ctx); return nil }))
		service.Add(srv.Worker("control", func(ctx context.Context) error { return managed.Run(ctx, nc) }))
	}
	connections := srv.Serve("moor", endpoint)
	if events := cfg.Ward.Events; !events.Disabled {
		consumer, err := newEventConsumer(c.Need[jetstream.JetStream](), events, kicks.Events(), ins, logger)
		if err != nil {
			return nil, fmt.Errorf("ward's events: %w", err)
		}
		// Stopped at once, so that a kick under way takes no time from the
		// drain of the connections.
		remember, err := newEndedConsumer(c.Need[jetstream.JetStream](), events, node, ended, logger)
		if err != nil {
			return nil, fmt.Errorf("ward's events: %w", err)
		}
		connections = srv.Together(connections, srv.Serve("ward-events", consumer), srv.Serve("ward-ended", remember))
	}
	service.Add(connections)
	if hook := cfg.Ward.Webhook; hook.Address != "" {
		mux := http.NewServeMux()
		mux.Handle(hook.Path, webhooks)
		hooks := srv.HTTP(hook.Address, &http.Server{
			Handler:           mux,
			ReadHeaderTimeout: readHeaderTimeout,
			IdleTimeout:       idleTimeout,
			ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelDebug),
		})
		servers["webhook"] = hooks.Addr
		service.Add(srv.Serve("webhook", hooks))
	}
	service.Add(srv.Worker("config", live.Run))
	if announcer != nil {
		service.Add(srv.Serve("announce", announcer))
	}
	service.Add(srv.Hook("started", func(context.Context) error {
		addrs := map[string]net.Addr{}
		for name, addr := range servers {
			if a := addr(); a != nil {
				addrs[name] = a
				logger.Info("listening", slog.String("listener", name), slog.String("address", a.String()))
			}
		}
		if started := w.options.Started; started != nil {
			started(addrs)
		}
		return nil
	}, nil))
	return &Service{lifecycle: service}, nil
}

// applyAll prepares every part for cfg and switches them only when all
// prepared, so that a configuration applies whole or not at all.
func applyAll(cfg *config.Config, parts ...func(*config.Config) (func(), error)) error {
	commits := make([]func(), 0, len(parts))
	for _, prepare := range parts {
		commit, err := prepare(cfg)
		if err != nil {
			return err
		}
		commits = append(commits, commit)
	}
	for _, commit := range commits {
		commit()
	}
	return nil
}
