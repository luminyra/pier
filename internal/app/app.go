// Package app runs pier: it loads the configuration, connects to NATS, serves
// clients, webhooks and the admin address, reloads and shuts down.
package app

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/luminyra/conf"
	"github.com/luminyra/conf/consul"
	dovenats "github.com/luminyra/dove/nats"
	"github.com/luminyra/mint"
	"github.com/luminyra/moor"
	moornats "github.com/luminyra/moor/nats"
	"github.com/luminyra/obs/oteldove"
	"github.com/luminyra/obs/telemetry"
	"github.com/luminyra/pier/internal/config"
	"github.com/luminyra/pier/internal/gateway"
	"github.com/luminyra/seal"
	"github.com/luminyra/sl"
	"github.com/luminyra/srv"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// Options are the parts of Run that a test or a main function chooses.
type Options struct {
	// Version is reported in telemetry and /status.
	Version string
	// Log receives the log; nil means standard error.
	Log io.Writer
	// Lookup reads the environment; nil means os.LookupEnv.
	Lookup func(string) (string, bool)
	// Started, when set, is called once every listener accepts, with the
	// bound address of each: "tcp", "ws", "admin" and "webhook".
	Started func(map[string]net.Addr)
}

const readHeaderTimeout, idleTimeout = 10 * time.Second, 2 * time.Minute

// Program returns how pier loads its configuration: from a Consul key when
// PIER_CONSUL_KEY is set, then the file that -config or PIER_CONFIG names,
// then PIER_ variables.
func Program(lookup func(string) (string, bool)) (conf.Program, []conf.Trigger) {
	if lookup == nil {
		lookup = os.LookupEnv
	}
	program := conf.Program{Name: "pier", Decode: config.Decode, Keys: "yaml", Env: true, Lookup: lookup}
	key, ok := lookup("PIER_CONSUL_KEY")
	if !ok || key == "" {
		return program, nil
	}
	kv := consul.KVConfig{Key: key}
	kv.Addr, _ = lookup("PIER_CONSUL_ADDR")
	kv.Token, _ = lookup("PIER_CONSUL_TOKEN")
	program.Sources = []conf.Source{consul.KV(kv, config.Decode)}
	return program, []conf.Trigger{consul.Changes(kv)}
}

// Run serves until ctx ends. args are the command-line arguments.
func Run(ctx context.Context, args []string, o Options) error {
	out := o.Log
	if out == nil {
		out = os.Stderr
	}
	program, triggers := Program(o.Lookup)
	program.Output = out
	live, err := program.Watch[config.Config](args, append(triggers, conf.Signal(syscall.SIGHUP))...)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return err
		}
		return srv.UsageError(err)
	}
	cfg := live.Get()
	logger := sl.New(out, cfg.Log, telemetry.LogMiddleware())
	slog.SetDefault(logger)

	tc := cfg.Telemetry
	tc.Prometheus = tc.Prometheus || !cfg.Admin.Disabled
	ins, err := telemetry.Setup(ctx, tc, telemetry.WithService("pier", o.Version), telemetry.WithErrorLogger(logger))
	if err != nil {
		return fmt.Errorf("telemetry: %w", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := ins.Shutdown(ctx); err != nil {
			logger.Warn("telemetry not flushed", slog.Any("error", err))
		}
	}()
	// With telemetry.otlp_logs, records also go to the collector. The
	// error logger above stays as it was, so failed exports are not exported.
	logger = slog.New(ins.LogHandler(logger.Handler()))
	slog.SetDefault(logger)

	nodeID := cfg.NodeID(o.Lookup, nil)
	logger = logger.With(slog.String("node", nodeID))
	verifier, err := seal.NewVerifier(seal.VerifierConfig{
		Issuer: cfg.Auth.Issuer, Audience: cfg.Auth.Audience, Algorithms: cfg.Auth.Algorithms,
		Leeway: cfg.Auth.Leeway, Keys: seal.JWKS(cfg.Auth.JWKSURL, cfg.Auth.JWKS),
	})
	if err != nil {
		return srv.UsageError(fmt.Errorf("auth: %w", err))
	}
	var tlsConfig *tls.Config
	var certificates *mint.Store
	if cfg.TLS != nil {
		files := *cfg.TLS
		files.Logger = logger
		if certificates, err = mint.New(files); err != nil {
			return srv.UsageError(fmt.Errorf("tls: %w", err))
		}
		// WebSocket upgrades need HTTP/1.1.
		if tlsConfig, err = mint.ServerTLS(mint.ServerOptions{Certificates: certificates, Base: &tls.Config{NextProtos: []string{"http/1.1"}}}); err != nil {
			return srv.UsageError(fmt.Errorf("tls: %w", err))
		}
	}

	nc, err := connect(cfg.NATS, nodeID, logger)
	if err != nil {
		return fmt.Errorf("nats: %w", err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		return fmt.Errorf("nats: %w", err)
	}
	locator, err := moornats.NewLocator(ctx, moornats.Config{JetStream: js, Bucket: cfg.Routes.Bucket, Replicas: cfg.Routes.Replicas})
	if err != nil {
		return fmt.Errorf("routes: %w", err)
	}
	direct, err := dovenats.NewDirect(dovenats.DirectConfig{Conn: nc, Prefix: cfg.NATS.PushPrefix})
	if err != nil {
		return fmt.Errorf("push: %w", err)
	}
	defer direct.Close()
	exchange, err := dovenats.NewExchange(dovenats.ExchangeConfig{Conn: nc, Prefix: cfg.NATS.RPCPrefix})
	if err != nil {
		return fmt.Errorf("rpc: %w", err)
	}
	defer exchange.Close()

	node := &moor.Server{
		Auth:           &gateway.Auth{Verifier: verifier, Audience: cfg.Auth.Audience, QueryParameter: queryParameter(cfg.Auth.QueryParameter)},
		ListenTCP:      cfg.Listen.TCP,
		ListenWS:       cfg.Listen.WS,
		TLSConfig:      tlsConfig,
		CheckOrigin:    checkOrigin(cfg.Listen.AllowedOrigins),
		Node:           nodeID,
		Locator:        locator,
		Broker:         direct,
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
	metrics := gateway.NewMetrics(ins.MeterProvider(), logger, node.Stats)
	node.Observe = metrics.Observe
	gw := gateway.New(gateway.Options{
		Node: nodeID, Requester: oteldove.Requester(ins, exchange), Metrics: metrics, Logger: logger,
	})
	node.Handler = gw.Handle
	webhooks := gateway.NewWebhooks(routerKicker{node}, cfg.Auth.Audience, metrics, logger, nil)
	apply := func(cfg *config.Config) {
		if err := gw.Apply(cfg); err != nil {
			logger.Error("configuration not applied", slog.Any("error", err))
			return
		}
		webhooks.Apply(cfg.Webhook)
	}
	apply(cfg)
	live.OnChange(func(_, next *config.Config) {
		apply(next)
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

	servers := map[string]func() net.Addr{"tcp": node.TCPAddr, "ws": node.WSAddr}
	if !cfg.Admin.Disabled {
		admin := srv.HTTP(cfg.Admin.Address, &http.Server{
			Handler:           adminHandler(service, ins.PrometheusHandler(), cfg.Admin.AllowRemote, status(node, nodeID, o.Version, live)),
			ReadHeaderTimeout: readHeaderTimeout,
			IdleTimeout:       idleTimeout,
		})
		servers["admin"] = admin.Addr
		service.Add(srv.Serve("admin", admin))
	}
	if certificates != nil {
		service.Add(srv.Worker("certificates", certificates.Run))
	}
	service.Add(srv.Serve("moor", node))
	if w := cfg.Webhook; w.Address != "" {
		mux := http.NewServeMux()
		mux.Handle(w.Path, webhooks)
		hooks := srv.HTTP(w.Address, &http.Server{
			Handler:           mux,
			ReadHeaderTimeout: readHeaderTimeout,
			IdleTimeout:       idleTimeout,
			ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelDebug),
		})
		servers["webhook"] = hooks.Addr
		service.Add(srv.Serve("webhook", hooks))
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
		if o.Started != nil {
			o.Started(addrs)
		}
		return nil
	}, nil))
	return service.Run(ctx)
}

// connect opens the NATS connection, which reconnects for as long as pier
// runs.
func connect(c config.NATS, node string, logger *slog.Logger) (*natsgo.Conn, error) {
	opts := []natsgo.Option{
		natsgo.Name("pier " + node),
		natsgo.MaxReconnects(-1),
		natsgo.DisconnectErrHandler(func(_ *natsgo.Conn, err error) {
			if err != nil {
				logger.Warn("disconnected from NATS", slog.Any("error", err))
			}
		}),
		natsgo.ReconnectHandler(func(nc *natsgo.Conn) {
			logger.Info("reconnected to NATS", slog.String("server", nc.ConnectedUrlRedacted()))
		}),
		natsgo.ErrorHandler(func(_ *natsgo.Conn, sub *natsgo.Subscription, err error) {
			attrs := []any{slog.Any("error", err)}
			if sub != nil {
				attrs = append(attrs, slog.String("subject", sub.Subject))
			}
			logger.Warn("NATS error", attrs...)
		}),
	}
	if c.CredsFile != "" {
		opts = append(opts, natsgo.UserCredentials(c.CredsFile))
	}
	return natsgo.Connect(c.URL, opts...)
}

// routerKicker kicks through the node's router, which exists once the node
// has started.
type routerKicker struct{ node *moor.Server }

func (k routerKicker) Kick(ctx context.Context, reason moor.Reason, text string, targets ...moor.Target) error {
	r := k.node.Router()
	if r == nil {
		return errors.New("pier: the node has not started")
	}
	return r.Kick(ctx, reason, text, targets...)
}

func queryParameter(name string) string {
	if name == "-" {
		return ""
	}
	return name
}

// checkOrigin admits upgrades without an Origin, as native apps send, from
// the same origin, and from the allowed ones. Nil keeps moor's default.
func checkOrigin(allowed []string) func(*http.Request) bool {
	if len(allowed) == 0 {
		return nil
	}
	any := slices.Contains(allowed, "*")
	return func(r *http.Request) bool {
		origin := r.Header.Get("Origin")
		if origin == "" || any || slices.ContainsFunc(allowed, func(a string) bool { return strings.EqualFold(a, origin) }) {
			return true
		}
		u, err := url.Parse(origin)
		return err == nil && strings.EqualFold(u.Host, r.Host)
	}
}

type statusBody struct {
	Node        string   `json:"node"`
	Version     string   `json:"version"`
	Connections int      `json:"connections"`
	Pending     int      `json:"pending"`
	Services    []string `json:"services"`
}

func status(node *moor.Server, nodeID, version string, live *conf.Live[config.Config]) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		stats := node.Stats()
		body := statusBody{Node: nodeID, Version: version, Connections: stats.Connections, Pending: stats.Pending, Services: []string{}}
		for _, s := range live.Get().Services {
			body.Services = append(body.Services, fmt.Sprintf("%d %s %s", s.ID, s.Name, s.SubjectOf()))
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(body)
	}
}

func adminHandler(service *srv.App, metrics http.Handler, allowRemote bool, status http.HandlerFunc) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /livez", srv.LiveHandler())
	mux.Handle("GET /readyz", service.ReadyHandler())
	mux.Handle("GET /metrics", metrics)
	var h http.Handler = status
	if !allowRemote {
		h = loopbackOnly(h)
	}
	mux.Handle("GET /status", h)
	return http.NewCrossOriginProtection().Handler(mux)
}

// loopbackOnly admits peers on the loopback interface that also name it, which
// defeats DNS rebinding.
func loopbackOnly(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host, _, err := net.SplitHostPort(r.Host)
		if err != nil {
			host = strings.Trim(r.Host, "[]")
		}
		peer, err := netip.ParseAddrPort(r.RemoteAddr)
		ip, ipErr := netip.ParseAddr(host)
		if err != nil || !peer.Addr().Unmap().IsLoopback() || host != "localhost" && (ipErr != nil || !ip.IsLoopback()) {
			http.Error(w, "forbidden: available on the loopback interface only", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}
