package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/luminyra/ioc"
	"github.com/luminyra/obs/telemetry"
	"github.com/luminyra/pier/internal/config"
	"github.com/luminyra/pier/internal/control"
	"github.com/luminyra/seal/workload"
	"github.com/luminyra/srv"
	"github.com/luminyra/trans"
	ward "github.com/luminyra/ward/sdk/go"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type controller struct {
	cfg           *config.Config
	store         *control.Store
	nc            *nats.Conn
	version, node string
	service       *srv.App
}

func newControl(c *ioc.Container) (*Service, error) {
	cfg, w := c.Need[startup](), c.Need[wiring]()
	admin := cfg.Admin
	if admin.Disabled || admin.ConsoleApp == "" || admin.OperatorRole == "" || admin.OperatorRole == admin.ConsoleRole ||
		strings.ContainsFunc(admin.OperatorRole, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) {
		return nil, srv.UsageError(errors.New("pier control requires admin.console_app and distinct viewer and operator roles"))
	}
	auth := cfg.Auth
	auth.Apps = []string{admin.ConsoleApp}
	id := c.Need[*workload.Identity]()
	v, err := newVerifier(auth, id)
	if err != nil {
		return nil, srv.UsageError(fmt.Errorf("admin console: %w", err))
	}
	life := cfg.Lifecycle
	life.Logger = c.Need[*slog.Logger]()
	service, err := srv.New(life)
	if err != nil {
		return nil, srv.UsageError(err)
	}
	nc := c.Need[natsConn]().Conn
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s, err := control.Open(ctx, c.Need[jetstream.JetStream](), cfg.Config, true, life.Logger)
	if err != nil {
		return nil, fmt.Errorf("control buckets: %w", err)
	}
	api := controller{cfg.Config, s, nc, w.options.Version, string(c.Need[nodeID]()), service}
	service.Check("nats", func(context.Context) error {
		if !nc.IsConnected() {
			return errors.New("not connected to NATS")
		}
		return nil
	})
	mux := http.NewServeMux()
	mux.Handle("GET /livez", srv.LiveHandler())
	mux.Handle("GET /readyz", service.ReadyHandler())
	mux.Handle("GET /metrics", c.Need[*telemetry.Instruments]().PrometheusHandler())
	private := v.HTTP(http.HandlerFunc(api.serve))
	mux.HandleFunc("/v1/admin/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		private.ServeHTTP(w, r)
	})
	endpoint := srv.HTTP(admin.Address, &http.Server{Handler: http.NewCrossOriginProtection().Handler(mux), ReadHeaderTimeout: readHeaderTimeout, ReadTimeout: 15 * time.Second, IdleTimeout: idleTimeout})
	service.Add(srv.Serve("admin", endpoint))
	if id != nil {
		service.Add(srv.Worker("identity", id.Run))
	}
	service.Add(srv.Hook("started", func(context.Context) error {
		life.Logger.Info("control listening", slog.String("address", endpoint.Addr().String()))
		if started := w.options.Started; started != nil {
			started(map[string]net.Addr{"admin": endpoint.Addr()})
		}
		return nil
	}, nil))
	return &Service{lifecycle: service}, nil
}

func (c *controller) serve(w http.ResponseWriter, r *http.Request) {
	id, ok := ward.UserFromContext(r.Context())
	admin := c.cfg.Admin
	write := ok && id.AppID == admin.ConsoleApp && id.HasRole(admin.OperatorRole)
	path := strings.TrimPrefix(r.URL.Path, "/v1/admin/")
	if !write && (!ok || id.AppID != admin.ConsoleApp || !id.HasRole(admin.ConsoleRole) || r.Method != http.MethodGet || path != "status" && path != "cluster") {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	var result any
	var err error
	switch r.Method + " " + path {
	case "GET cluster", "GET status":
		var cluster control.Cluster
		cluster, err = c.store.Cluster(ctx)
		result = cluster
		if err == nil && path == "status" {
			result = c.status(ctx, cluster, write)
		}
	case "GET audit":
		q := r.URL.Query()
		before, limit := uint64(0), 100
		if q.Has("before") {
			before, err = strconv.ParseUint(q.Get("before"), 10, 64)
		}
		if q.Has("limit") && err == nil {
			limit, err = strconv.Atoi(q.Get("limit"))
		}
		if err != nil || limit < 1 || limit > 500 {
			err = control.ErrInvalid
			break
		}
		result, err = c.store.Audit(ctx, before, limit)
	case "GET devices":
		q := r.URL.Query()
		node := q.Get("node")
		var offset int
		if q.Has("offset") {
			offset, err = strconv.Atoi(q.Get("offset"))
		}
		if !config.ValidToken(node) || err != nil || offset < 0 {
			err = control.ErrInvalid
			break
		}
		result, err = control.Ask(ctx, c.nc, c.cfg.Routes.Bucket, node, offset, nil)
	case "POST publish", "POST rollback", "POST drain", "POST kick":
		result, err = c.command(ctx, r, control.Event{Actor: id.UserID, Action: path, Result: "attempt"})
	default:
		http.NotFound(w, r)
		return
	}
	switch {
	case err == nil:
		_ = trans.WriteJSON(w, http.StatusOK, result)
	case errors.Is(err, control.ErrInvalid):
		http.Error(w, "invalid policy or command", http.StatusBadRequest)
	case errors.Is(err, control.ErrConflict):
		http.Error(w, "stale revision, node or connection", http.StatusConflict)
	default:
		http.Error(w, "control dependency unavailable", http.StatusServiceUnavailable)
	}
}

func (c *controller) status(ctx context.Context, cluster control.Cluster, write bool) any {
	body := statusBody{Node: c.node, Version: c.version, Services: []string{}}
	online := 0
	for _, n := range cluster.Nodes {
		if !n.Online {
			continue
		}
		body.IdentitySigning = (online == 0 || body.IdentitySigning) && n.IdentitySigning
		online++
		body.Connections += n.Connections
		body.Pending += n.Pending
		body.Admission.Total += n.Admission.Total
		body.Admission.Users += n.Admission.Users
		body.Admission.Waiting += n.Admission.Waiting
		body.Admission.Sources += n.Admission.Sources
	}
	for _, s := range cluster.Releases[0].Services {
		service := config.Service{Name: s.Name, Subject: s.Subject}
		body.Services = append(body.Services, fmt.Sprintf("%d %s %s", s.ID, s.Name, service.SubjectOf()))
	}
	return struct {
		statusBody
		Live      bool `json:"live"`
		Ready     bool `json:"ready"`
		Connected bool `json:"nats_connected"`
		Control   bool `json:"control"`
		CanWrite  bool `json:"can_write"`
	}{body, true, c.service.Probe(ctx) == nil, c.nc.IsConnected(), true, write}
}

func (c *controller) command(ctx context.Context, r *http.Request, e control.Event) (any, error) {
	// No mutation without a durable intent. Never persist a request body,
	// authorization header, connection reference or dependency error.
	if err := c.store.Record(ctx, e); err != nil {
		return nil, err
	}
	err := c.execute(ctx, r, &e)
	e.Result = "ok"
	if errors.Is(err, control.ErrConflict) || errors.Is(err, control.ErrInvalid) {
		e.Result = "rejected"
	} else if err != nil {
		// A lost acknowledgement doesn't prove the operation failed.
		e.Result = "unknown"
	}
	audit, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	if logErr := c.store.Record(audit, e); logErr != nil {
		return nil, logErr
	}
	if err != nil {
		return nil, err
	}
	if e.Revision != 0 {
		return map[string]uint64{"revision": e.Revision}, nil
	}
	return map[string]bool{"ok": true}, nil
}

func (c *controller) execute(ctx context.Context, r *http.Request, e *control.Event) error {
	body := trans.JSONBody{MaxBytes: 512 << 10, DisallowUnknownFields: true}
	var err error
	switch e.Action {
	case "publish":
		var req struct {
			Base uint64 `json:"base"`
			control.Policy
		}
		if body.Decode(r.Body, &req) != nil || req.Base == 0 {
			return control.ErrInvalid
		}
		e.Revision, err = c.store.Publish(ctx, c.cfg, e.Actor, req.Base, req.Policy)
	case "rollback":
		var req struct{ Base, Revision uint64 }
		if body.Decode(r.Body, &req) != nil || req.Base == 0 {
			return control.ErrInvalid
		}
		e.Revision, err = c.store.Rollback(ctx, c.cfg, e.Actor, req.Base, req.Revision)
	case "drain":
		var req struct {
			Node     string `json:"node"`
			Draining *bool  `json:"draining"`
		}
		if body.Decode(r.Body, &req) != nil || req.Draining == nil || !config.ValidToken(req.Node) {
			return control.ErrInvalid
		}
		if !*req.Draining {
			e.Action = "resume"
		}
		err = c.store.SetDrain(ctx, req.Node, *req.Draining)
		if err == nil {
			e.Node = req.Node
		}
	case "kick":
		var t control.Target
		body.MaxBytes = 12 << 10
		if body.Decode(r.Body, &t) != nil || !config.ValidToken(t.Node) || t.User == "" || t.Device == "" || t.Connection == "" {
			return control.ErrInvalid
		}
		_, err = control.Ask(ctx, c.nc, c.cfg.Routes.Bucket, t.Node, 0, &t)
		if err == nil {
			e.Node, e.User, e.Device = t.Node, t.User, t.Device
		}
	}
	return err
}
