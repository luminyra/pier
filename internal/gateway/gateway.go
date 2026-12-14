// Package gateway is pier's behavior: it authenticates connections, answers
// its own commands, forwards the others to backends over NATS request and
// reply, and acts on ward's webhooks.
package gateway

import (
	"context"
	"crypto/rand"
	"log/slog"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/moor"
	"github.com/luminyra/pier/internal/config"
	"github.com/luminyra/resil"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
)

// Headers of a forwarded request. The payload is the client's, as it came.
const (
	HeaderUser      = "Pier-User"
	HeaderSession   = "Pier-Session"
	HeaderDevice    = "Pier-Device"
	HeaderPlatform  = "Pier-Platform"
	HeaderApp       = "Pier-App"
	HeaderCommand   = "Pier-Command"
	HeaderMethod    = "Pier-Method"
	HeaderRequestID = "Pier-Request-Id"
	HeaderNode      = "Pier-Node"
	HeaderTransport = "Pier-Transport"
)

// Commands of service 0, pier's own.
const (
	// CommandSetBackground records whether the app is in the background:
	// its payload is one byte, 1 for background and 0 for foreground.
	CommandSetBackground uint32 = 0x0000_0001
)

// Service returns the service ID of a command, its high 16 bits.
func Service(command uint32) uint16 { return uint16(command >> 16) }

// Method returns the method of a command, its low 16 bits.
func Method(command uint32) uint16 { return uint16(command) }

// Options configure a Gateway.
type Options struct {
	// Node is this node's ID, sent to backends.
	Node string
	// Requester carries requests to backends; its subjects are the
	// services' subjects.
	Requester dove.Requester
	Metrics   *Metrics
	// Tracer and Propagator, when set, trace forwarded requests and pass
	// the trace context to backends.
	Tracer     trace.Tracer
	Propagator propagation.TextMapPropagator
	Logger     *slog.Logger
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
	if o.Tracer == nil {
		o.Tracer = tracenoop.NewTracerProvider().Tracer(scope)
	}
	g := &Gateway{o: o}
	g.table.Store(&table{services: map[uint16]service{}})
	return g
}

// Apply switches to the services and limits of cfg, which is valid. The
// rate limit's buckets start full again when the limit changes.
func (g *Gateway) Apply(cfg *config.Config) error {
	t := &table{services: map[uint16]service{}}
	for _, s := range cfg.Services {
		t.services[uint16(s.ID)] = service{name: s.Name, subject: s.SubjectOf(), timeout: s.TimeoutOf()}
	}
	old := g.table.Load()
	if l := cfg.Limits; l.Rate > 0 {
		if old.limiter != nil && old.limits == l {
			t.limiter, t.limits = old.limiter, l
		} else {
			limiter, err := resil.NewKeyedLimiter(resil.LimiterConfig{Rate: l.Rate, Burst: l.Burst}, l.MaxSessions)
			if err != nil {
				return err
			}
			t.limiter, t.limits = limiter, l
		}
	}
	g.table.Store(t)
	return nil
}

// Handle is moor's Handler. Frames of one connection arrive one at a time,
// so forwarding them in turn keeps each client's order.
func (g *Gateway) Handle(ctx context.Context, req *moor.Request) error {
	t := g.table.Load()
	id := req.Conn.Identity()
	if t.limiter != nil && !t.limiter.Allow(limitKey(id)) {
		g.o.Metrics.request(ctx, serviceLabel(t, req.Command), CodeRateLimited, 0)
		return coded(CodeRateLimited, "pier: too many requests")
	}
	if Service(req.Command) == 0 {
		return g.own(ctx, req)
	}
	s, ok := t.services[Service(req.Command)]
	if !ok {
		g.o.Metrics.request(ctx, "unknown", CodeUnknownService, 0)
		return coded(CodeUnknownService, "pier: no service "+strconv.Itoa(int(Service(req.Command))))
	}
	return g.forward(ctx, req, id, s)
}

// limitKey is the session, which outlives a reconnection, or the device.
func limitKey(id moor.Identity) string {
	if id.Session != "" {
		return id.Session
	}
	return id.User + "/" + id.Device
}

func serviceLabel(t *table, command uint32) string {
	if Service(command) == 0 {
		return "pier"
	}
	if s, ok := t.services[Service(command)]; ok {
		return s.name
	}
	return "unknown"
}

// own answers the commands of service 0.
func (g *Gateway) own(ctx context.Context, req *moor.Request) error {
	start := time.Now()
	switch req.Command {
	case CommandSetBackground:
		if len(req.Payload) != 1 || req.Payload[0] > 1 {
			g.o.Metrics.request(ctx, "pier", CodeBadRequest, time.Since(start))
			return coded(CodeBadRequest, "pier: SetBackground takes one byte, 0 or 1")
		}
		if err := req.Conn.SetBackground(ctx, req.Payload[0] == 1); err != nil {
			// The flag is set on this node; the next route refresh
			// carries it to the cluster.
			g.o.Logger.WarnContext(ctx, "background state not recorded in the routes yet", slog.Any("error", err))
		}
		g.o.Metrics.request(ctx, "pier", codeOK, time.Since(start))
		return reply(req, nil)
	}
	g.o.Metrics.request(ctx, "pier", CodeUnknownCommand, 0)
	return coded(CodeUnknownCommand, "pier: no command "+strconv.Itoa(int(req.Command)))
}

// reply answers a request that asked for an answer, with a non-zero ID.
func reply(req *moor.Request, payload []byte) error {
	if req.ID == 0 {
		return nil
	}
	return req.Reply(payload)
}

func (g *Gateway) forward(ctx context.Context, req *moor.Request, id moor.Identity, s service) error {
	start := time.Now()
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	requestID := rand.Text()
	headers := map[string]string{
		HeaderUser:      id.User,
		HeaderDevice:    id.Device,
		HeaderApp:       id.Attrs[AttrApp],
		HeaderCommand:   strconv.FormatUint(uint64(req.Command), 10),
		HeaderMethod:    strconv.Itoa(int(Method(req.Command))),
		HeaderRequestID: requestID,
		HeaderNode:      g.o.Node,
		HeaderTransport: req.Conn.Transport(),
	}
	if id.Session != "" {
		headers[HeaderSession] = id.Session
	}
	if id.Platform != "" {
		headers[HeaderPlatform] = id.Platform
	}
	ctx, span := g.o.Tracer.Start(ctx, "send "+s.subject, trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(
		attribute.String("messaging.system", "nats"),
		attribute.String("messaging.operation.type", "send"),
		attribute.String("messaging.destination.name", s.subject),
		attribute.String("messaging.message.id", requestID),
		attribute.String("pier.service", s.name),
		attribute.Int64("pier.command", int64(req.Command)),
	))
	defer span.End()
	if g.o.Propagator != nil {
		g.o.Propagator.Inject(ctx, propagation.MapCarrier(headers))
	}
	answer, err := g.o.Requester.Request(ctx, dove.Message{ID: requestID, Topic: s.subject, Payload: req.Payload, Headers: headers})
	if err != nil {
		err = forwardError(err)
		code, _ := Describe(err)
		span.SetStatus(codes.Error, code)
		span.SetAttributes(attribute.String("error.type", code))
		g.o.Metrics.request(ctx, s.name, code, time.Since(start))
		level := slog.LevelDebug
		if code == CodeUnavailable || code == CodeTimeout {
			level = slog.LevelWarn
		}
		g.o.Logger.Log(ctx, level, "request failed", slog.String("service", s.name), slog.Uint64("command", uint64(req.Command)),
			slog.String("request_id", requestID), slog.String("user", id.User), slog.String("code", code), slog.Any("error", err))
		return err
	}
	g.o.Metrics.request(ctx, s.name, codeOK, time.Since(start))
	return reply(req, answer.Payload)
}
