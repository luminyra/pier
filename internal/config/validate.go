package config

import (
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/luminyra/hail"
	"github.com/luminyra/resil"
	"github.com/luminyra/veto"
)

type problems struct{ list []veto.Violation }

func (p *problems) add(field, format string, args ...any) {
	p.list = append(p.list, veto.Violation{Field: field, Reason: "INVALID", Message: fmt.Sprintf(format, args...)})
}

func (p *problems) check(field string, err error) {
	if err != nil {
		p.add(field, "%s", err)
	}
}

func (p *problems) nonNegative(field string, d time.Duration) {
	if d < 0 {
		p.add(field, "must not be negative")
	}
}

func (p *problems) address(field, addr string) {
	if _, _, err := net.SplitHostPort(addr); err != nil {
		p.add(field, "must be host:port")
	}
}

func at(list string, i int) string { return list + "[" + strconv.Itoa(i) + "]" }

// Validate reports every problem of the configuration at once, as a
// *veto.Error whose violations name fields by their keys.
func (c *Config) Validate() error {
	p := &problems{}
	if c.Node != "" && !ValidToken(c.Node) {
		p.add("node", "must not contain '.', '*', '>', spaces or other characters a NATS subject token cannot hold")
	}
	c.validateListen(p)
	c.validateAuth(p)
	c.validateNATS(p)
	c.validateConnections(p)
	c.validateServices(p)
	c.validateLimits(p)
	c.validateWebhook(p)
	if !c.Admin.Disabled {
		p.address("admin.address", c.Admin.Address)
	}
	if len(p.list) == 0 {
		return nil
	}
	return &veto.Error{Violations: p.list}
}

func (c *Config) validateListen(p *problems) {
	l := c.Listen
	if l.TCP == "" && l.WS == "" {
		p.add("listen", "needs tcp, ws or both")
	}
	if l.TCP != "" {
		p.address("listen.tcp", l.TCP)
	}
	if l.WS != "" {
		p.address("listen.ws", l.WS)
	}
	for i, o := range l.AllowedOrigins {
		if o == "*" {
			continue
		}
		if u, err := url.Parse(o); err != nil || u.Scheme == "" || u.Host == "" || u.Path != "" {
			p.add(at("listen.allowed_origins", i), `must be "*" or scheme://host[:port], got %q`, o)
		}
	}
	if t := c.TLS; t != nil {
		p.check("tls", t.Validate())
		if t.CertFile == "" && len(t.Certificates) == 0 {
			p.add("tls", "needs cert_file and key_file, or certificates")
		}
	}
}

func (c *Config) validateAuth(p *problems) {
	a := c.Auth
	if a.Issuer == "" {
		p.add("auth.issuer", "is required")
	}
	if len(a.Audience) == 0 {
		p.add("auth.audience", "needs at least one app ID")
	}
	for i, aud := range a.Audience {
		switch {
		case aud == "":
			p.add(at("auth.audience", i), "must not be empty")
		case strings.Contains(aud, ":"):
			// Connections are keyed "<app>:<user>".
			p.add(at("auth.audience", i), "must not contain ':'")
		}
	}
	if u, err := url.Parse(a.JWKSURL); err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
		p.add("auth.jwks_url", "must be an http or https URL")
	}
	p.check("auth.jwks", a.JWKS.Validate())
	for i, alg := range a.Algorithms {
		switch alg {
		case "RS256", "ES256", "EdDSA":
		default:
			p.add(at("auth.algorithms", i), "must be RS256, ES256 or EdDSA, got %q", alg)
		}
	}
	p.nonNegative("auth.leeway", a.Leeway)
	if a.QueryParameter == "" {
		p.add("auth.query_parameter", `is required; "-" turns it off`)
	}
}

func (c *Config) validateNATS(p *problems) {
	n := c.NATS
	if n.URL == "" {
		p.add("nats.url", "is required")
	}
	if !ValidSubject(n.RPCPrefix) {
		p.add("nats.rpc_prefix", "must be a NATS subject without wildcards")
	}
	if !ValidSubject(n.PushPrefix) {
		p.add("nats.push_prefix", "must be a NATS subject without wildcards")
	}
	if n.RPCPrefix == n.PushPrefix {
		p.add("nats.push_prefix", "must differ from rpc_prefix")
	}
	if !ValidToken(c.Routes.Bucket) || strings.ContainsAny(c.Routes.Bucket, "/\\") {
		p.add("routes.bucket", "must be a bucket name of letters, digits, '-' and '_'")
	}
	if c.Routes.Replicas < 1 || c.Routes.Replicas > 5 {
		p.add("routes.replicas", "must be 1 to 5")
	}
	p.nonNegative("routes.ttl", c.Routes.TTL)
}

func (c *Config) validateConnections(p *problems) {
	k := c.Connections
	p.nonNegative("connections.idle_timeout", k.IdleTimeout)
	p.nonNegative("connections.auth_timeout", k.AuthTimeout)
	p.nonNegative("connections.write_timeout", k.WriteTimeout)
	p.nonNegative("connections.handler_timeout", k.HandlerTimeout)
	if k.MaxFrameBytes < 0 {
		p.add("connections.max_frame_bytes", "must not be negative")
	}
	if k.QueueSize < 0 {
		p.add("connections.queue_size", "must not be negative")
	}
	if k.MaxConcurrency < 0 {
		p.add("connections.max_concurrency", "must not be negative")
	}
	if c.Drain.Rate < 0 {
		p.add("drain.rate", "must not be negative")
	}
}

func (c *Config) validateServices(p *problems) {
	ids, names := map[int]bool{}, map[string]bool{}
	for i, s := range c.Services {
		f := at("services", i)
		switch {
		case s.ID < 1 || s.ID > 0xffff:
			p.add(f+".id", "must be 1 to 65535; 0 is pier's own")
		case ids[s.ID]:
			p.add(f+".id", "%d is used twice", s.ID)
		}
		ids[s.ID] = true
		switch {
		case s.Name == "":
			p.add(f+".name", "is required")
		case names[s.Name]:
			p.add(f+".name", "%q is used twice", s.Name)
		}
		names[s.Name] = true
		if sub := s.SubjectOf(); sub != "" && !ValidSubject(sub) {
			p.add(f+".subject", "must be a NATS subject without wildcards")
		}
		p.nonNegative(f+".timeout", s.Timeout)
		if h := c.Connections.HandlerTimeout; h > 0 && s.TimeoutOf() > h {
			p.add(f+".timeout", "must be at most connections.handler_timeout (%s)", h)
		}
	}
}

func (c *Config) validateLimits(p *problems) {
	l := c.Limits
	if l.Rate < 0 {
		p.add("limits.rate", "must not be negative")
	} else if l.Rate > 0 {
		p.check("limits", resil.LimiterConfig{Rate: l.Rate, Burst: l.Burst}.Validate())
		if l.MaxSessions < 1 {
			p.add("limits.max_sessions", "must be positive")
		}
	}
}

func (c *Config) validateWebhook(p *problems) {
	w := c.Webhook
	if w.Address == "" {
		return
	}
	p.address("webhook.address", w.Address)
	if _, port, _ := net.SplitHostPort(w.Address); w.Address == c.Admin.Address && port != "0" && !c.Admin.Disabled {
		p.add("webhook.address", "must differ from admin.address")
	}
	if !strings.HasPrefix(w.Path, "/") {
		p.add("webhook.path", "must start with /")
	}
	if len(w.Secrets) == 0 {
		p.add("webhook.secrets", "needs at least one secret")
	}
	for i, s := range w.Secrets {
		if _, err := hail.ParseSecret(s); err != nil {
			p.add(at("webhook.secrets", i), "must be a secret as ward shows it, whsec_ and base64")
		}
	}
	if w.ForwardURL != "" {
		if u, err := url.Parse(w.ForwardURL); err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
			p.add("webhook.forward_url", "must be an http or https URL")
		}
	}
	p.nonNegative("webhook.forward_timeout", w.ForwardTimeout)
}

// WebhookSecrets parses the webhook secrets, which Validate checked.
func (w Webhook) WebhookSecrets() []hail.Secret {
	var out []hail.Secret
	for _, s := range w.Secrets {
		if secret, err := hail.ParseSecret(s); err == nil {
			out = append(out, secret)
		}
	}
	return out
}
