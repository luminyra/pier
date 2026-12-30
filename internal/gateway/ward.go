package gateway

import (
	"context"
	"log/slog"
	"net/http"
	"slices"
	"sync/atomic"

	"github.com/luminyra/moor"
	pier "github.com/luminyra/pier/api"
	"github.com/luminyra/pier/internal/config"
	"github.com/luminyra/ward/event"
	ward "github.com/luminyra/ward/sdk/go"
)

// Kicker closes connections anywhere in the cluster, as *moor.Router does.
type Kicker interface {
	Kick(ctx context.Context, reason moor.Reason, text string, targets ...moor.Target) error
}

// Kicks closes the connections of the sessions that ward ends and of the
// users and machines it deletes or disables, on every node, as ward's events tell: over
// NATS, through Events with ward.NewConsumer, or by webhook, through
// Webhooks.
type Kicks struct {
	// Ended, when set, is told before the connections close, so that a
	// client is not back at once with a token from before.
	Ended *ward.Ended

	kicker  Kicker
	apps    []string
	metrics *Metrics
	logger  *slog.Logger
}

// NewKicks returns the kicks of the connections of the apps in apps.
func NewKicks(kicker Kicker, apps []string, metrics *Metrics, logger *slog.Logger) *Kicks {
	if logger == nil {
		logger = slog.Default()
	}
	if metrics == nil {
		metrics = NewMetrics(nil, logger, nil)
	}
	return &Kicks{kicker: kicker, apps: apps, metrics: metrics, logger: logger}
}

// Events are the functions that act on ward's events. A failed kick returns
// its error, so that the event comes again; kicks are idempotent.
func (k *Kicks) Events() ward.Events {
	kick := ward.Events{User: k.user, Machine: k.machine, SessionEnded: k.sessionEnded}
	if k.Ended == nil {
		return kick
	}
	note := k.Ended.Events()
	return ward.Events{User: both(note.User, kick.User), Machine: both(note.Machine, kick.Machine), SessionEnded: both(note.SessionEnded, kick.SessionEnded)}
}

func both[M any](first, second func(context.Context, M) error) func(context.Context, M) error {
	return func(ctx context.Context, m M) error {
		if err := first(ctx, m); err != nil {
			return err
		}
		return second(ctx, m)
	}
}

// sessionEnded closes the session's connections. Connections are keyed by
// app and user, so an event closes only those of its own app.
func (k *Kicks) sessionEnded(ctx context.Context, m event.Message[event.SessionData]) error {
	d := m.Data
	if !slices.Contains(k.apps, d.AppID) || d.UserID == "" || d.SessionID == "" {
		return nil
	}
	return k.kick(ctx, m.Type, moor.Reason(pier.ReasonSessionEnded), "session ended: "+string(d.Reason),
		d.AppID, d.UserID, d.SessionID)
}

// user closes every connection of a deleted or disabled user to the app.
// ward lets apps share a pool of users and sends each app its own event.
func (k *Kicks) user(ctx context.Context, m event.Message[event.UserData]) error {
	d := m.Data
	if !slices.Contains(k.apps, d.AppID) || d.User.UserID == "" {
		return nil
	}
	switch {
	case m.Type == event.UserDeleted:
		return k.kick(ctx, m.Type, moor.Reason(pier.ReasonUserDeleted), "user deleted", d.AppID, d.User.UserID, "")
	case m.Type == event.UserUpdated && d.User.Disabled:
		return k.kick(ctx, m.Type, moor.Reason(pier.ReasonUserDisabled), "user disabled", d.AppID, d.User.UserID, "")
	}
	return nil
}

// machine does for a machine, such as an agent, what user does for a user.
// Its connections are keyed by its ID in the same way.
func (k *Kicks) machine(ctx context.Context, m event.Message[event.MachineData]) error {
	d := m.Data
	if !slices.Contains(k.apps, d.AppID) || d.Machine.MachineID == "" {
		return nil
	}
	switch {
	case m.Type == event.MachineDeleted:
		return k.kick(ctx, m.Type, moor.Reason(pier.ReasonUserDeleted), "machine deleted", d.AppID, d.Machine.MachineID, "")
	case m.Type == event.MachineUpdated && d.Machine.Disabled:
		return k.kick(ctx, m.Type, moor.Reason(pier.ReasonUserDisabled), "machine disabled", d.AppID, d.Machine.MachineID, "")
	}
	return nil
}

func (k *Kicks) kick(ctx context.Context, t event.Type, reason moor.Reason, text, app, user, session string) error {
	if err := k.kicker.Kick(ctx, reason, text, moor.Target{User: pier.UserKey(app, user), Session: session}); err != nil {
		return err
	}
	k.metrics.kick(ctx, string(t))
	k.logger.InfoContext(ctx, "connections closed by ward's event", slog.String("type", string(t)),
		slog.String("app", app), slog.String("user", user), slog.String("session", session), slog.String("reason", text))
	return nil
}

// Webhooks receives ward's webhooks and gives them to Kicks. Apply sets its
// secrets; until then, and without any, it answers 404.
type Webhooks struct {
	kicks   *Kicks
	logger  *slog.Logger
	handler atomic.Pointer[http.Handler]
}

// NewWebhooks returns a receiver of ward's webhooks for kicks.
func NewWebhooks(kicks *Kicks, logger *slog.Logger) *Webhooks {
	if logger == nil {
		logger = slog.Default()
	}
	return &Webhooks{kicks: kicks, logger: logger}
}

// Apply switches to the secrets of cfg, which is valid.
func (w *Webhooks) Apply(cfg config.Webhook) error {
	commit, err := w.Prepare(cfg)
	if err != nil {
		return err
	}
	commit()
	return nil
}

// Prepare checks cfg and builds the handler that Apply would switch to
// without switching; commit switches.
func (w *Webhooks) Prepare(cfg config.Webhook) (commit func(), err error) {
	if len(cfg.Secrets) == 0 && len(cfg.AppSecrets) == 0 {
		return func() { w.handler.Store(nil) }, nil
	}
	h, err := ward.Webhook{Events: w.kicks.Events(), Secrets: cfg.Secrets, AppSecrets: cfg.AppSecrets, Logger: w.logger}.Handler()
	if err != nil {
		return nil, err
	}
	return func() { w.handler.Store(&h) }, nil
}

func (w *Webhooks) ServeHTTP(rw http.ResponseWriter, r *http.Request) {
	h := w.handler.Load()
	if h == nil {
		http.NotFound(rw, r)
		return
	}
	recorder := &statusRecorder{ResponseWriter: rw, status: http.StatusOK}
	(*h).ServeHTTP(recorder, r)
	w.kicks.metrics.webhook(r.Context(), recorder.status)
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

// Unwrap lets http.ResponseController reach the underlying writer.
func (s *statusRecorder) Unwrap() http.ResponseWriter { return s.ResponseWriter }

func (s *statusRecorder) WriteHeader(status int) {
	s.status = status
	s.ResponseWriter.WriteHeader(status)
}
