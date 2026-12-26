package gateway

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/luminyra/moor"
	"github.com/luminyra/obs/otelmoor"
	"github.com/luminyra/obs/telemetry"
	pier "github.com/luminyra/pier/api"
	"github.com/luminyra/pier/internal/admission"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
)

// scope names pier's meter and tracer.
const scope = "github.com/luminyra/pier"

// platforms are the platform values that label metrics; others count as
// "other" and an empty one as "unknown", which bounds the label's values.
var platforms = map[string]bool{"android": true, "ios": true, "macos": true, "windows": true, "web": true, "linux": true, "other": true}

func platformLabel(p string) string {
	switch {
	case p == "":
		return "unknown"
	case platforms[p]:
		return p
	}
	return "other"
}

// maxCodes bounds the distinct backend codes that label metrics; later
// ones, and codes longer than maxCodeLen, count as codeOther.
const (
	maxCodes   = 64
	maxCodeLen = 64
	codeOther  = "OTHER"
)

// pierCodes label metrics as they are.
var pierCodes = map[string]bool{
	codeOK: true, pier.CodeInternal: true, pier.CodeUnknownService: true, pier.CodeUnknownCommand: true,
	pier.CodeBadRequest: true, pier.CodeRateLimited: true, pier.CodeUnavailable: true, pier.CodeTimeout: true,
	pier.CodeTooLarge: true, pier.CodeUnauthorized: true,
}

// Metrics records pier's metrics and logs moor's events. The connection
// metrics are otelmoor's: moor.connections, moor.connections.pending,
// moor.connection.duration, moor.connection.events and
// moor.messages.dropped.
type Metrics struct {
	logger   *slog.Logger
	conns    *otelmoor.Metrics
	requests metric.Float64Histogram
	kicks    metric.Int64Counter
	webhooks metric.Int64Counter
	refused  metric.Int64Counter

	mu    sync.Mutex
	codes map[string]bool // backend codes seen, at most maxCodes
}

// NewMetrics registers the instruments with mp, nil for none, and observes
// stats for the pending connections gauge.
func NewMetrics(mp metric.MeterProvider, logger *slog.Logger, stats func() moor.Stats) *Metrics {
	if mp == nil {
		mp = noop.NewMeterProvider()
	}
	if logger == nil {
		logger = slog.Default()
	}
	meter := mp.Meter(scope)
	m := &Metrics{logger: logger, conns: otelmoor.New(telemetry.New(telemetry.WithMeterProvider(mp)),
		otelmoor.Config{Platforms: slices.Sorted(maps.Keys(platforms)), Stats: stats})}
	var errRequests, errKicks, errWebhooks, errRefused error
	m.requests, errRequests = meter.Float64Histogram("pier.request.duration", metric.WithUnit("s"),
		metric.WithDescription("Duration of client requests by service and result code."),
		metric.WithExplicitBucketBoundaries(0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10))
	m.kicks, errKicks = meter.Int64Counter("pier.kicks",
		metric.WithDescription("Kicks that ward's events caused, by event type."))
	m.webhooks, errWebhooks = meter.Int64Counter("pier.webhooks",
		metric.WithDescription("Webhooks received from ward, by HTTP status answered."))
	m.refused, errRefused = meter.Int64Counter("pier.connections.refused",
		metric.WithDescription("Connections refused by connections.max_*, or for want of a source, by reason."))
	if err := errors.Join(errRequests, errKicks, errWebhooks, errRefused); err != nil {
		logger.Warn("pier: metric instruments not created", slog.Any("error", err))
	}
	// The API returns usable instruments with an error, but a meter
	// provider may not: fall back to no-op ones.
	fallback := noop.NewMeterProvider().Meter(scope)
	if m.requests == nil {
		m.requests, _ = fallback.Float64Histogram("pier.request.duration")
	}
	if m.kicks == nil {
		m.kicks, _ = fallback.Int64Counter("pier.kicks")
	}
	if m.webhooks == nil {
		m.webhooks, _ = fallback.Int64Counter("pier.webhooks")
	}
	if m.refused == nil {
		m.refused, _ = fallback.Int64Counter("pier.connections.refused")
	}
	m.codes = map[string]bool{}
	return m
}

// Observe is moor's Server.Observe: it records the event and logs it.
func (m *Metrics) Observe(e moor.Event) {
	if _, ok := errors.AsType[*admission.Error](e.Err); ok && e.Kind == moor.Refused {
		e.Reason = moor.ReasonOverloaded // what the client was told
	}
	m.conns.Observe(e)
	ctx := context.Background()
	switch e.Kind {
	case moor.Connected, moor.Disconnected:
		if m.logger.Enabled(ctx, slog.LevelDebug) {
			attrs := []slog.Attr{slog.String("user", e.Identity.User), slog.String("device", e.Identity.Device),
				slog.String("session", e.Identity.Session), slog.String("platform", e.Identity.Platform), slog.String("transport", e.Transport)}
			if e.Kind == moor.Disconnected {
				attrs = append(attrs, slog.String("reason", e.Reason.String()), slog.Duration("duration", e.Duration))
			}
			m.logger.LogAttrs(ctx, slog.LevelDebug, e.Kind.String(), attrs...)
		}
	case moor.Refused, moor.Overflow, moor.RefreshFailed:
		level := slog.LevelDebug
		if e.Kind == moor.Overflow {
			level = slog.LevelWarn
		}
		attrs := []slog.Attr{slog.String("transport", e.Transport), slog.String("reason", e.Reason.String())}
		if e.Identity.User != "" {
			attrs = append(attrs, slog.String("user", e.Identity.User), slog.String("session", e.Identity.Session))
		}
		if e.Err != nil {
			attrs = append(attrs, slog.Any("error", e.Err))
		}
		m.logger.LogAttrs(ctx, level, e.Kind.String(), attrs...)
	}
}

func (m *Metrics) request(ctx context.Context, service, code string, d time.Duration) {
	m.requests.Record(ctx, d.Seconds(), metric.WithAttributes(attribute.String("service", service), attribute.String("code", m.codeLabel(code))))
}

// codeLabel bounds the code label's values: pier's own codes and OK as they
// are, the first maxCodes backend codes too, and codeOther for the rest.
func (m *Metrics) codeLabel(code string) string {
	if pierCodes[code] {
		return code
	}
	if len(code) > maxCodeLen {
		return codeOther
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.codes[code] {
		if len(m.codes) >= maxCodes {
			return codeOther
		}
		m.codes[code] = true
	}
	return code
}

// Refused counts a connection that a limit refused.
func (m *Metrics) Refused(r admission.Reason) {
	m.refused.Add(context.Background(), 1, metric.WithAttributes(attribute.String("reason", string(r))))
}

func (m *Metrics) kick(ctx context.Context, event string) {
	m.kicks.Add(ctx, 1, metric.WithAttributes(attribute.String("event", event)))
}

func (m *Metrics) webhook(ctx context.Context, status int) {
	m.webhooks.Add(ctx, 1, metric.WithAttributes(attribute.Int("status", status)))
}
