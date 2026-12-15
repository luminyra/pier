package config

import (
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/luminyra/resil"
	"github.com/luminyra/veto"
	ward "github.com/luminyra/ward/sdk"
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
	c.validateWard(p)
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
	if u, err := url.Parse(a.Issuer); err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
		p.add("auth.issuer", "must be ward's public URL, such as https://auth.example.com")
	}
	if len(a.Apps) == 0 {
		p.add("auth.apps", "needs at least one app ID")
	}
	for i, app := range a.Apps {
		switch {
		case app == "":
			p.add(at("auth.apps", i), "must not be empty")
		case strings.Contains(app, ":"):
			// Connections are keyed "<app>:<user>".
			p.add(at("auth.apps", i), "must not contain ':'")
		}
	}
	if a.JWKSURL != "" {
		switch u, err := url.Parse(a.JWKSURL); {
		case err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "":
			p.add("auth.jwks_url", "must be an http or https URL")
		case u.Scheme == "http" && !a.JWKS.AllowHTTP && !loopback(u.Hostname()):
			p.add("auth.jwks_url", "must be https, or set auth.jwks.allow_http")
		}
	}
	p.check("auth.jwks", a.JWKS.Validate())
	p.nonNegative("auth.leeway", a.Leeway)
	if a.QueryParameter == "" {
		p.add("auth.query_parameter", `is required; "-" turns it off`)
	}
	switch id := a.Identity; {
	case id.Secret != "" && id.SecretFile != "":
		p.add("auth.identity", "needs at most one of secret and secret_file")
	case id.Secret != "":
		if _, err := DecodeSecret(id.Secret); err != nil {
			p.add("auth.identity.secret", "%s", err)
		}
	}
}

// MinIdentitySecret is the least number of bytes of the identity secret, as
// seal/pass requires.
const MinIdentitySecret = 32

// DecodeSecret decodes an identity secret as the ward SDK decodes its
// gateway secrets: base64, standard or URL-safe, padded or not, of at least
// MinIdentitySecret bytes.
func DecodeSecret(s string) ([]byte, error) {
	s = strings.TrimSpace(s)
	for _, enc := range []*base64.Encoding{base64.StdEncoding, base64.RawStdEncoding, base64.URLEncoding, base64.RawURLEncoding} {
		if b, err := enc.DecodeString(s); err == nil {
			if len(b) < MinIdentitySecret {
				return nil, fmt.Errorf("must be base64 of at least %d bytes", MinIdentitySecret)
			}
			return b, nil
		}
	}
	return nil, errors.New("must be base64, such as the output of openssl rand -base64 48")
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

func (c *Config) validateWard(p *problems) {
	if e := c.Ward.Events; !e.Disabled {
		if !ValidToken(e.Stream) || strings.ContainsAny(e.Stream, "/\\") {
			p.add("ward.events.stream", "must be a stream name of letters, digits, '-' and '_'")
		}
		if !ValidSubject(e.SubjectPrefix) {
			p.add("ward.events.subject_prefix", "must be a NATS subject without wildcards")
		}
		if !ValidToken(e.Group) || strings.ContainsAny(e.Group, "/\\") {
			p.add("ward.events.group", "must be a name of letters, digits, '-' and '_'")
		}
	}
	w := c.Ward.Webhook
	if w.Address == "" {
		if len(w.Secrets) > 0 || len(w.AppSecrets) > 0 {
			p.add("ward.webhook.address", "is required with secrets")
		}
		return
	}
	p.address("ward.webhook.address", w.Address)
	if _, port, _ := net.SplitHostPort(w.Address); w.Address == c.Admin.Address && port != "0" && !c.Admin.Disabled {
		p.add("ward.webhook.address", "must differ from admin.address")
	}
	if !strings.HasPrefix(w.Path, "/") {
		p.add("ward.webhook.path", "must start with /")
	}
	for app := range w.AppSecrets {
		if !slices.Contains(c.Auth.Apps, app) {
			p.add("ward.webhook.app_secrets."+app, "is not one of auth.apps")
		}
	}
	if _, err := (ward.Webhook{Secrets: w.Secrets, AppSecrets: w.AppSecrets}).Handler(); err != nil {
		p.add("ward.webhook.secrets", "%s; give secrets or app_secrets as ward showed them (whsec_...)", strings.TrimPrefix(err.Error(), "ward: "))
	}
}

// loopback reports whether host names the loopback interface.
func loopback(host string) bool {
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
