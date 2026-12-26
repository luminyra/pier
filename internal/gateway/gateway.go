// Package gateway is pier's behavior: it authenticates connections, answers
// its own commands, forwards the others to backends over NATS request and
// reply with the caller's identity in seal/pass headers, and closes the
// connections whose session or user ward ends.
package gateway

import (
	"context"
	"crypto/rand"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/errs"
	"github.com/luminyra/moor"
	pier "github.com/luminyra/pier/api"
	"github.com/luminyra/pier/internal/config"
	"github.com/luminyra/resil"
	"github.com/luminyra/seal/pass"
)

// Options configure a Gateway.
type Options struct {
	// Node is this node's ID, sent to backends.
	Node string
	// Requester carries requests to backends; its subjects are the
	// services' subjects. Wrap it with oteldove.Requester to trace
	// forwarded requests and pass the trace context to backends.
	Requester dove.Requester
	// MaxReply is the largest answer that is passed on, or 0 for any. A
	// WebSocket connection carries none beyond connections.max_frame_bytes,
	// and would end.
	MaxReply int
	Metrics  *Metrics
	Logger   *slog.Logger
}

// Gateway answers client requests. Apply sets its services and limits.
type Gateway struct {
	o     Options
	table atomic.Pointer[table]
}

type table struct {
	services map[uint16]service
	limiter  *resil.KeyedLimiter // nil without a limit
	limits   config.Limits       // that limiter applies
	signer   *pass.Signer        // nil writes the identity unsigned
}

type service struct {
	name, subject string
	timeout       time.Duration
}

// New returns a Gateway without services.
func New(o Options) *Gateway {
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	if o.Metrics == nil {
		o.Metrics = NewMetrics(nil, o.Logger, nil)
	}
	g := &Gateway{o: o}
	g.table.Store(&table{services: map[uint16]service{}})
	return g
}

// Apply switches to the services, limits and identity secret of cfg, which
// is valid. The rate limit's buckets start full again when the limit
// changes. It fails, and changes nothing, when the secret's file cannot be
// read.
func (g *Gateway) Apply(cfg *config.Config) error {
	commit, err := g.Prepare(cfg)
	if err != nil {
		return err
	}
	commit()
	return nil
}

// Prepare checks cfg and builds what Apply would switch to without
// switching; commit switches. Use it to apply cfg together with other
// parts, all or none.
func (g *Gateway) Prepare(cfg *config.Config) (commit func(), err error) {
	t := &table{services: map[uint16]service{}}
	secret, err := cfg.Auth.Identity.Load()
	if err != nil {
		return nil, err
	}
	if secret != nil {
		if t.signer, err = pass.NewSigner(pass.SignerConfig{Secret: secret}); err != nil {
			return nil, err
		}
	}
	for _, s := range cfg.Services {
		if s.ID < 1 || s.ID > math.MaxUint16 {
			return nil, fmt.Errorf("pier: service %q: id %d is not 1 to 65535", s.Name, s.ID)
		}
		t.services[uint16(s.ID)] = service{name: s.Name, subject: s.SubjectOf(), timeout: s.TimeoutOf()}
	}
	old := g.table.Load()
	if l := cfg.Limits; l.Rate > 0 {
		if old.limiter != nil && old.limits == l {
			t.limiter, t.limits = old.limiter, l
		} else {
			limiter, err := resil.NewKeyedLimiter(resil.LimiterConfig{Rate: l.Rate, Burst: l.Burst}, l.MaxSessions)
			if err != nil {
				return nil, err
			}
			t.limiter, t.limits = limiter, l
		}
	}
	return func() {
		if t.signer == nil {
			g.o.Logger.Warn("pier: identity signing disabled")
		}
		g.table.Store(t)
	}, nil
}

// IdentitySigning reports the active signing state after a successful Apply.
func (g *Gateway) IdentitySigning() bool { return g.table.Load().signer != nil }

// Handle is moor's Handler. Frames of one connection arrive one at a time,
// so forwarding them in turn keeps each client's order.
func (g *Gateway) Handle(ctx context.Context, req *moor.Request) error {
	t := g.table.Load()
	id := req.Conn.Identity()
	if t.limiter != nil && !t.limiter.Allow(limitKey(id)) {
		g.o.Metrics.request(ctx, serviceLabel(t, req.Command), pier.CodeRateLimited, 0)
		return coded(pier.CodeRateLimited, "pier: too many requests")
	}
	if pier.Service(req.Command) == 0 {
		return g.own(ctx, req)
	}
	s, ok := t.services[pier.Service(req.Command)]
	if !ok {
		g.o.Metrics.request(ctx, "unknown", pier.CodeUnknownService, 0)
		return coded(pier.CodeUnknownService, "pier: no service "+strconv.Itoa(int(pier.Service(req.Command))))
	}
	return g.forward(ctx, req, id, s, t.signer)
}

// limitKey is the session, which outlives a reconnection, or the app's
// user and the device.
func limitKey(id moor.Identity) string {
	if id.Session != "" {
		return id.Session
	}
	return id.User + "/" + id.Device
}

func serviceLabel(t *table, command uint32) string {
	if pier.Service(command) == 0 {
		return "pier"
	}
	if s, ok := t.services[pier.Service(command)]; ok {
		return s.name
	}
	return "unknown"
}

// own answers the commands of service 0.
func (g *Gateway) own(ctx context.Context, req *moor.Request) error {
	start := time.Now()
	if req.Command == pier.CommandSetBackground {
		if len(req.Payload) != 1 || req.Payload[0] > 1 {
			g.o.Metrics.request(ctx, "pier", pier.CodeBadRequest, time.Since(start))
			return coded(pier.CodeBadRequest, "pier: SetBackground takes one byte, 0 or 1")
		}
		if err := req.Conn.SetBackground(ctx, req.Payload[0] == 1); err != nil {
			// The flag is set on this node; the next route refresh
			// carries it to the cluster.
			g.o.Logger.WarnContext(ctx, "background state not recorded in the routes yet", slog.Any("error", err))
		}
		g.o.Metrics.request(ctx, "pier", codeOK, time.Since(start))
		return reply(req, nil)
	}
	g.o.Metrics.request(ctx, "pier", pier.CodeUnknownCommand, 0)
	return coded(pier.CodeUnknownCommand, "pier: no command "+strconv.Itoa(int(req.Command)))
}

// reply answers a request that asked for an answer, with a non-zero ID.
func reply(req *moor.Request, payload []byte) error {
	if req.ID == 0 {
		return nil
	}
	return req.Reply(payload)
}

func (g *Gateway) forward(ctx context.Context, req *moor.Request, id moor.Identity, s service, signer *pass.Signer) error {
	start := time.Now()
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	requestID := rand.Text()
	headers := make(map[string]string, len(id.Attrs)+6)
	pier.Request{Command: req.Command, ID: requestID, Node: g.o.Node, Transport: req.Conn.Transport()}.Write(headers)
	if err := writeIdentity(headers, id.Attrs, signer); err != nil {
		// The identity was written once at authentication; it reads back.
		g.o.Metrics.request(ctx, s.name, pier.CodeInternal, time.Since(start))
		return errs.Wrap(err, "pier: identity not forwarded", errs.Code.Attr(pier.CodeInternal))
	}
	answer, err := g.o.Requester.Request(ctx, dove.Message{ID: requestID, Topic: s.subject, Payload: req.Payload, Headers: headers})
	if err == nil && g.o.MaxReply > 0 && len(answer.Payload) > g.o.MaxReply {
		err = fmt.Errorf("an answer of %d bytes, of at most %d: %w", len(answer.Payload), g.o.MaxReply, dove.ErrTooLarge)
	}
	if err != nil {
		err = forwardError(err)
		code, _ := Describe(err)
		g.o.Metrics.request(ctx, s.name, code, time.Since(start))
		level := slog.LevelDebug
		if code == pier.CodeUnavailable || code == pier.CodeTimeout || code == pier.CodeTooLarge && len(answer.Payload) > 0 {
			level = slog.LevelWarn
		}
		g.o.Logger.Log(ctx, level, "request failed", slog.String("service", s.name), slog.Uint64("command", uint64(req.Command)),
			slog.String("request_id", requestID), slog.String("user", id.User), slog.String("code", code), slog.Any("error", err))
		return err
	}
	g.o.Metrics.request(ctx, s.name, codeOK, time.Since(start))
	return reply(req, answer.Payload)
}

// writeIdentity writes the identity headers that a connection's Attrs hold
// into headers, signed with signer, or as they are without one.
func writeIdentity(headers, attrs map[string]string, signer *pass.Signer) error {
	if signer == nil {
		maps.Copy(headers, attrs)
		return nil
	}
	who, err := pass.Read(pass.MapCarrier(attrs))
	if err != nil {
		return err
	}
	return signer.Write(pass.MapCarrier(headers), who)
}
