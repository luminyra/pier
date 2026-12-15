// Package app runs pier: it loads the configuration, assembles pier's parts
// in an ioc container, and runs them with srv: the client listeners, the
// admin address, ward's events and webhooks, reloads and shutdown.
package app

import (
	"context"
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
	"github.com/luminyra/ioc"
	"github.com/luminyra/moor"
	"github.com/luminyra/obs/telemetry"
	"github.com/luminyra/pier/internal/config"
	"github.com/luminyra/sl"
	"github.com/luminyra/srv"
	natsgo "github.com/nats-io/nats.go"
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
	logger := sl.New(out, live.Get().Log, telemetry.LogMiddleware())
	slog.SetDefault(logger)

	c := ioc.New()
	register(c, wiring{options: o, live: live, base: logger})
	defer func() {
		// What fails to close is reported without failing the run.
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := c.Close(ctx); err != nil {
			logger.Warn("not every resource closed cleanly", slog.Any("error", err))
		}
	}()
	s, err := c.Resolve[*Service]()
	if err != nil {
		return err
	}
	return s.Run(ctx)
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
	IdentitySigning bool     `json:"identity_signing"`
	Node            string   `json:"node"`
	Version         string   `json:"version"`
	Connections     int      `json:"connections"`
	Pending         int      `json:"pending"`
	Services        []string `json:"services"`
}

func status(node *moor.Server, nodeID, version string, live *conf.Live[config.Config], signing func() bool) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		stats := node.Stats()
		body := statusBody{IdentitySigning: signing(), Node: nodeID, Version: version, Connections: stats.Connections, Pending: stats.Pending, Services: []string{}}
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
