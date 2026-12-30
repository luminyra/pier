package config

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	dovenats "github.com/luminyra/dove/nats"
	"github.com/luminyra/pier/internal/admission"
	"github.com/luminyra/resil"
	"github.com/luminyra/seal/box"
	"github.com/luminyra/veto"
	ward "github.com/luminyra/ward/sdk/go"
)

func nonNegative(p *veto.Collector, field string, d time.Duration) {
	if d < 0 {
		p.Addf(field, "must not be negative")
	}
}

func address(p *veto.Collector, field, addr string) {
	if _, _, err := net.SplitHostPort(addr); err != nil {
		p.Addf(field, "must be host:port")
	}
}

func at(list string, i int) string { return list + "[" + strconv.Itoa(i) + "]" }

// Validate reports every problem of the configuration at once, as a
// *veto.Error whose violations name fields by their keys.
func (c *Config) Validate() error {
	p := &veto.Collector{}
	if c.Node != "" && !ValidToken(c.Node) {
		p.Addf("node", "must not contain '.', '*', '>', spaces or other characters a NATS subject token cannot hold")
	}
	c.validateListen(p)
	c.validateAuth(p)
	c.validateNATS(p)
	c.validateConnections(p)
	c.validateServices(p)
	c.validateLimits(p)
	c.validateWard(p)
	if !c.Admin.Disabled {
		address(p, "admin.address", c.Admin.Address)
	}
	if c.Admin.AuditRetention < time.Hour {
		p.Addf("admin.audit_retention", "must be at least 1h")
	}
	if c.Admin.ConsoleApp != "" {
		separator := func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }
		if strings.ContainsFunc(c.Admin.ConsoleApp, separator) {
			p.Addf("admin.console_app", "must be a Ward app ID without whitespace or control characters")
		}
		if c.Admin.ConsoleRole == "" || strings.ContainsFunc(c.Admin.ConsoleRole, separator) {
			p.Addf("admin.console_role", "must be a Ward app role without whitespace or control characters")
		}
	}
	return p.Err()
}

func (c *Config) validateListen(p *veto.Collector) {
	l := c.Listen
	if l.TCP == "" && l.WS == "" {
		p.Addf("listen", "needs tcp, ws or both")
	}
	if l.TCP != "" {
		address(p, "listen.tcp", l.TCP)
	}
	if l.WS != "" {
		address(p, "listen.ws", l.WS)
	}
	for i, o := range l.AllowedOrigins {
		if o == "*" {
			continue
		}
		if u, err := url.Parse(o); err != nil || u.Scheme == "" || u.Host == "" || u.Path != "" {
			p.Addf(at("listen.allowed_origins", i), `must be "*" or scheme://host[:port], got %q`, o)
		}
	}
	if _, bad := admission.ParseProxies(l.TrustedProxies); bad >= 0 {
		p.Addf(at("listen.trusted_proxies", bad), "must be an address or CIDR prefix")
	}
	if t := c.TLS; t != nil {
		p.Check("tls", t.Validate())
		if t.CertFile == "" && len(t.Certificates) == 0 {
			p.Addf("tls", "needs cert_file and key_file, or certificates")
		}
	}
}

func (c *Config) validateAuth(p *veto.Collector) {
	a := c.Auth
	if veto.URL(a.Issuer) != nil {
		p.Addf("auth.issuer", "must be ward's public URL, such as https://auth.example.com")
	}
	if len(a.Apps) == 0 {
		p.Addf("auth.apps", "needs at least one app ID")
	}
	for i, app := range a.Apps {
		switch {
		case app == "":
			p.Addf(at("auth.apps", i), "must not be empty")
		case strings.Contains(app, ":"):
			// Connections are keyed "<app>:<user>".
			p.Addf(at("auth.apps", i), "must not contain ':'")
		}
	}
	if a.JWKSURL != "" {
		rule := veto.HTTPS(veto.Loopback)
		if a.JWKS.AllowHTTP {
			rule = veto.URL
		}
		if rule(a.JWKSURL) != nil {
			p.Addf("auth.jwks_url", "must be an https URL, or http with auth.jwks.allow_http")
		}
	}
	p.Check("auth.jwks", a.JWKS.Validate())
	nonNegative(p, "auth.leeway", a.Leeway)
	if a.QueryParameter == "" {
		p.Addf("auth.query_parameter", `is required; "-" turns it off`)
	}
	switch id := a.Identity; {
	case id.Secret != "" && id.SecretFile != "":
		p.Addf("auth.identity", "needs at most one of secret and secret_file")
	case id.Secret != "":
		_, err := DecodeSecret(id.Secret)
		p.Check("auth.identity.secret", err)
	}
}

// MinIdentitySecret is the least number of bytes of the identity secret, as
// seal/pass requires.
const MinIdentitySecret = 32

// DecodeSecret decodes an identity secret as the ward SDK decodes its
// gateway secrets: base64, standard or URL-safe, padded or not, of at least
// MinIdentitySecret bytes.
func DecodeSecret(s string) ([]byte, error) {
	b, err := box.DecodeBase64(s)
	switch {
	case err != nil:
		return nil, errors.New("must be base64, such as the output of openssl rand -base64 48")
	case len(b) < MinIdentitySecret:
		return nil, fmt.Errorf("must be base64 of at least %d bytes", MinIdentitySecret)
	}
	return b, nil
}

// Load returns the identity secret, read from its file when secret_file is
// set, or nil when there is none.
func (id Identity) Load() ([]byte, error) {
	s := id.Secret
	if id.SecretFile != "" {
		data, err := os.ReadFile(id.SecretFile)
		if err != nil {
			return nil, fmt.Errorf("auth.identity.secret_file: %w", err)
		}
		if s = strings.TrimSpace(string(data)); s == "" {
			return nil, errors.New("auth.identity.secret_file: the file is empty")
		}
	}
	if s == "" {
		return nil, nil
	}
	secret, err := DecodeSecret(s)
	if err != nil {
		return nil, fmt.Errorf("auth.identity: the secret %w", err)
	}
	return secret, nil
}

func (c *Config) validateNATS(p *veto.Collector) {
	n := c.NATS
	if n.URL == "" {
		p.Addf("nats.url", "is required")
	}
	p.Check("nats.url", dovenats.CheckURL(n.URL))
	if !ValidSubject(n.RPCPrefix) {
		p.Addf("nats.rpc_prefix", "must be a NATS subject without wildcards")
	}
	if !ValidSubject(n.PushPrefix) {
		p.Addf("nats.push_prefix", "must be a NATS subject without wildcards")
	}
	if n.RPCPrefix == n.PushPrefix {
		p.Addf("nats.push_prefix", "must differ from rpc_prefix")
	}
	if !ValidToken(c.Routes.Bucket) || strings.ContainsAny(c.Routes.Bucket, "/\\") {
		p.Addf("routes.bucket", "must be a bucket name of letters, digits, '-' and '_'")
	}
	if c.Routes.Replicas < 1 || c.Routes.Replicas > 5 {
		p.Addf("routes.replicas", "must be 1 to 5")
	}
	nonNegative(p, "routes.ttl", c.Routes.TTL)
}

func (c *Config) validateConnections(p *veto.Collector) {
	k := c.Connections
	nonNegative(p, "connections.idle_timeout", k.IdleTimeout)
	nonNegative(p, "connections.auth_timeout", k.AuthTimeout)
	nonNegative(p, "connections.write_timeout", k.WriteTimeout)
	nonNegative(p, "connections.handler_timeout", k.HandlerTimeout)
	if k.MaxFrameBytes < 0 {
		p.Addf("connections.max_frame_bytes", "must not be negative")
	}
	if k.QueueSize < 0 {
		p.Addf("connections.queue_size", "must not be negative")
	}
	if k.MaxConcurrency < 0 {
		p.Addf("connections.max_concurrency", "must not be negative")
	}
	for _, l := range []struct {
		name string
		n    int
	}{{"max_total", k.MaxTotal}, {"max_waiting", k.MaxWaiting}, {"max_waiting_per_network", k.MaxWaitingPerNetwork}, {"max_per_network", k.MaxPerNetwork}, {"max_waiting_per_source", k.MaxWaitingPerSource}, {"max_per_source", k.MaxPerSource}, {"max_per_user", k.MaxPerUser}} {
		if l.n < 0 {
			p.Addf("connections."+l.name, "must not be negative; 0 is no limit")
		}
	}
	if k.MaxTotal > 0 && (k.MaxWaiting == 0 || k.MaxWaiting >= k.MaxTotal) {
		p.Addf("connections.max_waiting", "must be from 1 to below max_total (%d), which leaves the rest to those who have signed in", k.MaxTotal)
	}
	if c.Drain.Rate < 0 {
		p.Addf("drain.rate", "must not be negative")
	}
}

// ValidatePolicy checks the reloadable part of a managed gateway against
// the same constraints as a standalone gateway.
func (c *Config) ValidatePolicy() error {
	p := &veto.Collector{}
	c.validateServices(p)
	c.validateLimits(p)
	return p.Err()
}

func (c *Config) validateServices(p *veto.Collector) {
	ids, names := map[int]bool{}, map[string]bool{}
	for i, s := range c.Services {
		f := at("services", i)
		switch {
		case s.ID < 1 || s.ID > 0xffff:
			p.Addf(f+".id", "must be 1 to 65535; 0 is pier's own")
		case ids[s.ID]:
			p.Addf(f+".id", "%d is used twice", s.ID)
		}
		ids[s.ID] = true
		switch {
		case s.Name == "":
			p.Addf(f+".name", "is required")
		case names[s.Name]:
			p.Addf(f+".name", "%q is used twice", s.Name)
		}
		names[s.Name] = true
		if sub := s.SubjectOf(); sub != "" && !ValidSubject(sub) {
			p.Addf(f+".subject", "must be a NATS subject without wildcards")
		}
		nonNegative(p, f+".timeout", s.Timeout)
		if h := c.Connections.HandlerTimeout; h > 0 && s.TimeoutOf() > h {
			p.Addf(f+".timeout", "must be at most connections.handler_timeout (%s)", h)
		}
	}
}

func (c *Config) validateLimits(p *veto.Collector) {
	l := c.Limits
	if l.Rate < 0 {
		p.Addf("limits.rate", "must not be negative")
	} else if l.Rate > 0 {
		p.Check("limits", resil.LimiterConfig{Rate: l.Rate, Burst: l.Burst}.Validate())
		if l.MaxSessions < 1 {
			p.Addf("limits.max_sessions", "must be positive")
		}
	}
}

func (c *Config) validateWard(p *veto.Collector) {
	if c.Ward.TokenTTL <= 0 || c.Ward.TokenTTL > 24*time.Hour {
		p.Addf("ward.token_ttl", "must be ward's tokens.access_ttl, up to 24h")
	}
	if e := c.Ward.Events; !e.Disabled {
		if !ValidToken(e.Stream) || strings.ContainsAny(e.Stream, "/\\") {
			p.Addf("ward.events.stream", "must be a stream name of letters, digits, '-' and '_'")
		}
		if !ValidSubject(e.SubjectPrefix) {
			p.Addf("ward.events.subject_prefix", "must be a NATS subject without wildcards")
		}
		if !ValidToken(e.Group) || strings.ContainsAny(e.Group, "/\\") {
			p.Addf("ward.events.group", "must be a name of letters, digits, '-' and '_'")
		}
	}
	w := c.Ward.Webhook
	if w.Address == "" {
		if len(w.Secrets) > 0 || len(w.AppSecrets) > 0 {
			p.Addf("ward.webhook.address", "is required with secrets")
		}
		return
	}
	address(p, "ward.webhook.address", w.Address)
	if _, port, _ := net.SplitHostPort(w.Address); w.Address == c.Admin.Address && port != "0" && !c.Admin.Disabled {
		p.Addf("ward.webhook.address", "must differ from admin.address")
	}
	if !strings.HasPrefix(w.Path, "/") {
		p.Addf("ward.webhook.path", "must start with /")
	}
	for app := range w.AppSecrets {
		if !slices.Contains(c.Auth.Apps, app) {
			p.Addf("ward.webhook.app_secrets."+app, "is not one of auth.apps")
		}
	}
	if _, err := (ward.Webhook{Secrets: w.Secrets, AppSecrets: w.AppSecrets}).Handler(); err != nil {
		p.Addf("ward.webhook.secrets", "%s; give secrets or app_secrets as ward showed them (whsec_...)", strings.TrimPrefix(err.Error(), "ward: "))
	}
}
