package gateway

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/luminyra/moor"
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

// Metrics records pier's metrics and logs moor's events.
type Metrics struct {
	logger   *slog.Logger
	requests metric.Float64Histogram
	events   metric.Int64Counter
	dropped  metric.Int64Counter
	kicks    metric.Int64Counter
	webhooks metric.Int64Counter

	mu    sync.Mutex
	conns map[connKey]int64
}

type connKey struct{ transport, platform string }

// NewMetrics registers the instruments with mp, nil for none, and observes
// stats for the connection gauges.
func NewMetrics(mp metric.MeterProvider, logger *slog.Logger, stats func() moor.Stats) *Metrics {
	if mp == nil {
		mp = noop.NewMeterProvider()
	}
	if logger == nil {
		logger = slog.Default()
	}
	meter := mp.Meter(scope)
	m := &Metrics{logger: logger, conns: map[connKey]int64{}}
	m.requests, _ = meter.Float64Histogram("pier.request.duration", metric.WithUnit("s"),
		metric.WithDescription("Duration of client requests by service and result code."),
		metric.WithExplicitBucketBoundaries(0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10))
	m.events, _ = meter.Int64Counter("pier.connection.events",
		metric.WithDescription("Connections refused or closed for overflow, and failed refreshes, by event and reason."))
	m.dropped, _ = meter.Int64Counter("pier.push.dropped",
		metric.WithDescription("Frames from other nodes that this node's inbox dropped because it fell behind."))
	m.kicks, _ = meter.Int64Counter("pier.kicks",
		metric.WithDescription("Kicks that ward's webhooks caused, by event type."))
	m.webhooks, _ = meter.Int64Counter("pier.webhooks",
		metric.WithDescription("Webhooks received, by event type and HTTP status answered."))
	conns, _ := meter.Int64ObservableGauge("pier.connections",
		metric.WithDescription("Admitted connections by transport and platform."))
	pending, _ := meter.Int64ObservableGauge("pier.connections.pending",
		metric.WithDescription("Connections still authenticating."))
	_, _ = meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		m.mu.Lock()
		for k, n := range m.conns {
			o.ObserveInt64(conns, n, metric.WithAttributes(attribute.String("transport", k.transport), attribute.String("platform", k.platform)))
		}
		m.mu.Unlock()
		if stats != nil {
			o.ObserveInt64(pending, int64(stats().Pending))
		}
		return nil
	}, conns, pending)
	return m
}

// Observe is moor's Server.Observe.
func (m *Metrics) Observe(e moor.Event) {
	ctx := context.Background()
	switch e.Kind {
	case moor.Connected, moor.Disconnected:
		k := connKey{e.Transport, platformLabel(e.Identity.Platform)}
		m.mu.Lock()
		if e.Kind == moor.Connected {
			m.conns[k]++
		} else {
			m.conns[k]--
		}
		m.mu.Unlock()
		if m.logger.Enabled(ctx, slog.LevelDebug) {
			attrs := []slog.Attr{slog.String("user", e.Identity.User), slog.String("device", e.Identity.Device),
				slog.String("session", e.Identity.Session), slog.String("platform", e.Identity.Platform), slog.String("transport", e.Transport)}
			if e.Kind == moor.Disconnected {
				attrs = append(attrs, slog.String("reason", e.Reason.String()), slog.Duration("duration", e.Duration))
			}
			m.logger.LogAttrs(ctx, slog.LevelDebug, e.Kind.String(), attrs...)
		}
	case moor.Refused, moor.Overflow, moor.RefreshFailed:
		m.events.Add(ctx, 1, metric.WithAttributes(attribute.String("event", e.Kind.String()), attribute.String("reason", e.Reason.String())))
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
	case moor.Dropped:
		m.dropped.Add(ctx, int64(e.Count))
	}
}

func (m *Metrics) request(ctx context.Context, service, code string, d time.Duration) {
	m.requests.Record(ctx, d.Seconds(), metric.WithAttributes(attribute.String("service", service), attribute.String("code", code)))
}

func (m *Metrics) kick(ctx context.Context, event string) {
	m.kicks.Add(ctx, 1, metric.WithAttributes(attribute.String("event", event)))
}

func (m *Metrics) webhook(ctx context.Context, event string, status int) {
	m.webhooks.Add(ctx, 1, metric.WithAttributes(attribute.String("event", event), attribute.Int("status", status)))
}
