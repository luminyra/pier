package app

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/luminyra/conf"
	dovenats "github.com/luminyra/dove/nats"
	"github.com/luminyra/ioc"
	"github.com/luminyra/mint"
	"github.com/luminyra/moor"
	moornats "github.com/luminyra/moor/nats"
	"github.com/luminyra/obs/oteldove"
	"github.com/luminyra/obs/telemetry"
	"github.com/luminyra/pier/internal/config"
	"github.com/luminyra/pier/internal/gateway"
	"github.com/luminyra/srv"
	ward "github.com/luminyra/ward/sdk"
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
	c.Provide(func(c *ioc.Container) (*ward.Verifier, error) {
		v, err := newVerifier(c.Need[startup]().Auth)
		if err != nil {
			return nil, srv.UsageError(fmt.Errorf("auth: %w", err))
		}
		return v, nil
	})
	c.Provide(func(c *ioc.Container) (listenTLS, error) {
		cfg := c.Need[startup]().TLS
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
	c.Provide(newService)
}

// newVerifier verifies ward's access tokens. With jwks_url, ward's keys are
// fetched there instead of at <issuer>/.well-known/jwks.json.
func newVerifier(a config.Auth) (*ward.Verifier, error) {
	jwks := a.JWKS
	if a.JWKSURL != "" {
		from := strings.TrimSuffix(a.Issuer, "/") + "/.well-known/jwks.json"
		to, err := url.Parse(a.JWKSURL)
		if err != nil {
			return nil, err
		}
		base := http.DefaultTransport
		if jwks.Client != nil && jwks.Client.Transport != nil {
			base = jwks.Client.Transport
		}
		jwks.Client = &http.Client{Timeout: 10 * time.Second, Transport: keysAt{from: from, to: to, next: base}}
	}
	return ward.NewVerifier(ward.VerifierConfig{Issuer: a.Issuer, Apps: a.Apps, JWKS: jwks, Leeway: a.Leeway})
}

// keysAt sends the request for one URL, that of ward's keys, to another.
type keysAt struct {
	from string
	to   *url.URL
	next http.RoundTripper
}

func (k keysAt) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.String() == k.from {
		r = r.Clone(r.Context())
		r.URL, r.Host = k.to, k.to.Host
	}
	return k.next.RoundTrip(r)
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

	server := &moor.Server{
		Auth:           &gateway.Auth{Verifier: verifier, Apps: cfg.Auth.Apps, QueryParameter: queryParameter(cfg.Auth.QueryParameter)},
		ListenTCP:      cfg.Listen.TCP,
		ListenWS:       cfg.Listen.WS,
		TLSConfig:      listen.config,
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
	gw := gateway.New(gateway.Options{
		Node: node, Requester: oteldove.Requester(ins, c.Need[*dovenats.Exchange]()), Metrics: metrics, Logger: logger,
	})
	server.Handler = gw.Handle
	kicks := gateway.NewKicks(routerKicker{server}, cfg.Auth.Apps, metrics, logger)
	webhooks := gateway.NewWebhooks(kicks, logger)

	// The services, limits, identity secret and webhook secrets apply at
	// once; the rest waits for a restart.
	apply := func(cfg *config.Config) error {
		return errors.Join(gw.Apply(cfg), webhooks.Apply(cfg.Ward.Webhook))
	}
	if err := apply(cfg.Config); err != nil {
		return nil, srv.UsageError(err)
	}
	live := w.live
	live.OnChange(func(_, next *config.Config) {
		if err := apply(next); err != nil {
			logger.Error("configuration not applied", slog.Any("error", err))
			return
		}
		logger.Info("configuration reloaded", slog.Int("services", len(next.Services)))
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
	service := srv.New(life)
	service.Check("nats", func(context.Context) error {
		if !nc.IsConnected() {
			return errors.New("not connected to NATS")
		}
		return nil
	})

	servers := map[string]func() net.Addr{"tcp": server.TCPAddr, "ws": server.WSAddr}
	if !cfg.Admin.Disabled {
		admin := srv.HTTP(cfg.Admin.Address, &http.Server{
			Handler:           adminHandler(service, ins.PrometheusHandler(), cfg.Admin.AllowRemote, status(server, node, w.options.Version, live)),
			ReadHeaderTimeout: readHeaderTimeout,
			IdleTimeout:       idleTimeout,
		})
		servers["admin"] = admin.Addr
		service.Add(srv.Serve("admin", admin))
	}
	if listen.certificates != nil {
		service.Add(srv.Worker("certificates", listen.certificates.Run))
	}
	service.Add(srv.Serve("moor", server))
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
	if events := cfg.Ward.Events; !events.Disabled {
		service.Add(srv.Worker("ward-events", consumeEvents(eventSource{
			js: c.Need[jetstream.JetStream](), cfg: events, ins: ins, logger: logger,
		}, kicks.Events())))
	}
	service.Add(srv.Worker("config", live.Run))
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
