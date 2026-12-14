package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/luminyra/hail"
	"github.com/luminyra/moor"
	"github.com/luminyra/pier/internal/config"
)

// Close reasons of the connections that ward's webhooks end. They are
// application reasons from 500 to 999, after which a client does not
// reconnect.
const (
	// ReasonSessionEnded closes the connections of a session that ward
	// ended; the text is "session ended: " and ward's reason, such as
	// logout or password_changed.
	ReasonSessionEnded moor.Reason = 500
	// ReasonUserDeleted closes every connection of a deleted user.
	ReasonUserDeleted moor.Reason = 501
	// ReasonUserDisabled closes every connection of a disabled user.
	ReasonUserDisabled moor.Reason = 502
)

// Kicker closes connections anywhere in the cluster, as *moor.Router does.
type Kicker interface {
	Kick(ctx context.Context, reason moor.Reason, text string, targets ...moor.Target) error
}

// Webhooks receives ward's webhooks: it closes the connections of ended
// sessions and of deleted or disabled users, and passes every verified
// webhook on to the app's backend when a forward URL is set. Apply sets its
// secrets and forwarding.
type Webhooks struct {
	kicker  Kicker
	apps    []string
	metrics *Metrics
	logger  *slog.Logger
	client  *http.Client
	cfg     atomic.Pointer[webhookConfig]
}

type webhookConfig struct {
	verifier   hail.Verifier
	forwardURL string
	timeout    time.Duration
}

// NewWebhooks returns a receiver that kicks with kicker the connections of
// the apps in apps. A nil client uses one of its own.
func NewWebhooks(kicker Kicker, apps []string, metrics *Metrics, logger *slog.Logger, client *http.Client) *Webhooks {
	if logger == nil {
		logger = slog.Default()
	}
	if client == nil {
		client = &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	}
	if metrics == nil {
		metrics = NewMetrics(nil, logger, nil)
	}
	w := &Webhooks{kicker: kicker, apps: apps, metrics: metrics, logger: logger, client: client}
	w.cfg.Store(&webhookConfig{})
	return w
}

// Apply switches to the secrets and forwarding of cfg.
func (w *Webhooks) Apply(cfg config.Webhook) {
	w.cfg.Store(&webhookConfig{
		verifier:   hail.Verifier{Secrets: cfg.WebhookSecrets()},
		forwardURL: cfg.ForwardURL,
		timeout:    cfg.ForwardTimeout,
	})
}

// event is what pier reads of a webhook.
type event struct {
	Type string `json:"type"`
	Data struct {
		AppID     string `json:"appId"`
		UserID    string `json:"userId"`
		SessionID string `json:"sessionId"`
		Reason    string `json:"reason"`
		User      struct {
			UserID   string `json:"userId"`
			Disabled bool   `json:"disabled"`
		} `json:"user"`
	} `json:"data"`
}

func (w *Webhooks) ServeHTTP(rw http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	if r.Method != http.MethodPost {
		rw.Header().Set("Allow", http.MethodPost)
		http.Error(rw, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	cfg := w.cfg.Load()
	body, err := cfg.verifier.VerifyRequest(r)
	if err != nil {
		w.logger.WarnContext(ctx, "webhook refused", slog.Any("error", err))
		status := http.StatusUnauthorized
		if errors.Is(err, hail.ErrBodyTooLarge) {
			status = http.StatusRequestEntityTooLarge
		}
		w.metrics.webhook(ctx, "invalid", status)
		http.Error(rw, "invalid webhook", status)
		return
	}
	var e event
	if err := json.Unmarshal(body, &e); err != nil {
		w.metrics.webhook(ctx, "invalid", http.StatusBadRequest)
		http.Error(rw, "invalid webhook body", http.StatusBadRequest)
		return
	}
	if err := w.act(ctx, e); err != nil {
		// ward retries, and kicks are idempotent.
		w.logger.ErrorContext(ctx, "webhook not acted on", slog.String("type", e.Type), slog.Any("error", err))
		w.metrics.webhook(ctx, e.Type, http.StatusServiceUnavailable)
		http.Error(rw, "try again", http.StatusServiceUnavailable)
		return
	}
	status := http.StatusNoContent
	if cfg.forwardURL != "" {
		status = w.forward(ctx, rw, r, cfg, body)
	} else {
		rw.WriteHeader(status)
	}
	w.metrics.webhook(ctx, e.Type, status)
}

// act kicks the connections that the event ends. Connections are keyed by
// app and user (UserKey), so an event closes only the connections of its
// own app; ward sends apps that share a pool of users one event each.
func (w *Webhooks) act(ctx context.Context, e event) error {
	app := e.Data.AppID
	if !slices.Contains(w.apps, app) {
		return nil
	}
	var reason moor.Reason
	var text, user string
	var target moor.Target
	switch {
	case e.Type == "session.ended" && e.Data.UserID != "" && e.Data.SessionID != "":
		reason, text, user = ReasonSessionEnded, "session ended: "+e.Data.Reason, e.Data.UserID
		target = moor.Target{User: UserKey(app, user), Session: e.Data.SessionID}
	case e.Type == "user.deleted" && e.Data.User.UserID != "":
		reason, text, user = ReasonUserDeleted, "user deleted", e.Data.User.UserID
		target = moor.Target{User: UserKey(app, user)}
	case e.Type == "user.updated" && e.Data.User.Disabled && e.Data.User.UserID != "":
		reason, text, user = ReasonUserDisabled, "user disabled", e.Data.User.UserID
		target = moor.Target{User: UserKey(app, user)}
	default:
		return nil
	}
	if err := w.kicker.Kick(ctx, reason, text, target); err != nil {
		return err
	}
	w.metrics.kick(ctx, e.Type)
	w.logger.InfoContext(ctx, "connections closed by webhook", slog.String("type", e.Type),
		slog.String("app", app), slog.String("user", user), slog.String("session", target.Session), slog.String("reason", e.Data.Reason))
	return nil
}

// forward passes the webhook on as it came and answers with the backend's
// status, or 502 when the backend fails, so that ward retries.
func (w *Webhooks) forward(ctx context.Context, rw http.ResponseWriter, r *http.Request, cfg *webhookConfig, body []byte) int {
	if cfg.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, cfg.timeout)
		defer cancel()
	}
	out, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.forwardURL, bytes.NewReader(body))
	if err != nil {
		return w.badGateway(ctx, rw, err)
	}
	for name, values := range r.Header {
		if name == "Content-Type" || strings.HasPrefix(name, "Webhook-") || name == "User-Agent" {
			out.Header[name] = values
		}
	}
	resp, err := w.client.Do(out)
	if err != nil {
		return w.badGateway(ctx, rw, err)
	}
	defer resp.Body.Close()
	answer, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode >= 500 {
		if v := resp.Header.Get("Retry-After"); v != "" {
			rw.Header().Set("Retry-After", v)
		}
		return w.badGateway(ctx, rw, errors.New("backend answered "+resp.Status))
	}
	for _, name := range []string{"Content-Type", "Retry-After"} {
		if v := resp.Header.Get(name); v != "" {
			rw.Header().Set(name, v)
		}
	}
	rw.WriteHeader(resp.StatusCode)
	_, _ = rw.Write(answer)
	return resp.StatusCode
}

func (w *Webhooks) badGateway(ctx context.Context, rw http.ResponseWriter, err error) int {
	w.logger.WarnContext(ctx, "webhook not forwarded", slog.Any("error", err))
	http.Error(rw, "backend unavailable", http.StatusBadGateway)
	return http.StatusBadGateway
}
