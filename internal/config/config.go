// Package config is pier's configuration: its types, strict decoding and
// validation.
package config

import (
	"errors"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/luminyra/codec/yaml"
	"github.com/luminyra/mint"
	"github.com/luminyra/obs/telemetry"
	"github.com/luminyra/seal"
	"github.com/luminyra/sl"
	"github.com/luminyra/srv"
)

// Config is the whole configuration. Fields tagged reload:"restart" keep
// their value until the next start; services, limits, the identity secret
// and the webhook secrets apply on reload.
type Config struct {
	// Node identifies this node in routes and names its push inbox. Empty
	// takes POD_NAME, then the host name, with every character that a NATS
	// subject token cannot hold replaced by '-'.
	Node        string           `yaml:"node" env:"NODE" reload:"restart"`
	Listen      Listen           `yaml:"listen" env:"LISTEN" reload:"restart"`
	TLS         *mint.Config     `yaml:"tls" reload:"restart"`
	Auth        Auth             `yaml:"auth" env:"AUTH"`
	NATS        NATS             `yaml:"nats" env:"NATS" reload:"restart"`
	Routes      Routes           `yaml:"routes" env:"ROUTES" reload:"restart"`
	Connections Connections      `yaml:"connections" env:"CONNECTIONS" reload:"restart"`
	Drain       Drain            `yaml:"drain" env:"DRAIN" reload:"restart"`
	Services    []Service        `yaml:"services"`
	Limits      Limits           `yaml:"limits" env:"LIMITS"`
	Ward        Ward             `yaml:"ward" env:"WARD"`
	Admin       Admin            `yaml:"admin" env:"ADMIN" reload:"restart"`
	Log         sl.Config        `yaml:"log" env:"LOG" reload:"restart"`
	Telemetry   telemetry.Config `yaml:"telemetry" env:"TELEMETRY" reload:"restart"`
	Lifecycle   srv.Config       `yaml:"lifecycle" env:"LIFECYCLE" reload:"restart"`
}

// Listen holds the client addresses. At least one is set.
type Listen struct {
	// TCP accepts raw TCP connections, with TLS when tls is set.
	TCP string `yaml:"tcp" env:"TCP" default:":7000"`
	// WS serves WebSocket upgrades on every path, with TLS when tls is set.
	WS string `yaml:"ws" env:"WS" default:":7001"`
	// AllowedOrigins are the Origin values of browsers allowed to upgrade,
	// such as https://app.example.com, or "*" for any. Requests without
	// an Origin, as native apps send, and same-origin requests are always
	// allowed.
	AllowedOrigins []string `yaml:"allowed_origins" env:"ALLOWED_ORIGINS"`
}

// Auth verifies ward's access tokens with ward's SDK, and signs the identity
// that pier forwards.
type Auth struct {
	// Issuer is ward's issuer setting, its public URL and the tokens' iss.
	Issuer string `yaml:"issuer" env:"ISSUER" required:"true" reload:"restart"`
	// Apps lists the IDs of the apps whose tokens are accepted, their aud.
	Apps []string `yaml:"apps" env:"APPS" required:"true" reload:"restart"`
	// JWKSURL fetches ward's keys from another address than
	// <issuer>/.well-known/jwks.json, such as ward's address inside the
	// cluster. Empty uses the issuer's.
	JWKSURL string          `yaml:"jwks_url" env:"JWKS_URL" reload:"restart"`
	JWKS    seal.JWKSConfig `yaml:"jwks" env:"JWKS" reload:"restart"`
	Leeway  time.Duration   `yaml:"leeway" env:"LEEWAY" default:"30s" reload:"restart"`
	// QueryParameter names the URL query parameter that may carry the token
	// of a WebSocket upgrade, for browsers, which cannot set headers.
	// "-" turns it off.
	QueryParameter string `yaml:"query_parameter" env:"QUERY_PARAMETER" default:"access_token" reload:"restart"`
	// Identity signs the Identity-* headers of forwarded requests.
	Identity Identity `yaml:"identity" env:"IDENTITY"`
}

// Identity signs the Identity-* headers that pier sends to backends, which
// check them with seal/pass, such as with the ward SDK's ReadIdentity.
// Without a secret the headers go unsigned, which is safe only where nothing
// but pier can publish on the request subjects.
type Identity struct {
	// Secret is shared with the backends: base64 of at least 32 bytes, as
	// the ward SDK's gateway_secrets take it. To rotate it, have the
	// backends accept the old and the new one, switch pier to the new
	// one, then drop the old one.
	Secret string `yaml:"secret" env:"SECRET" secret:"true"`
	// SecretFile holds the secret instead, read again on every reload.
	SecretFile string `yaml:"secret_file" env:"SECRET_FILE"`
}

// NATS is the connection to the NATS cluster that carries requests, pushes
// and routes.
type NATS struct {
	URL string `yaml:"url" env:"URL" default:"nats://127.0.0.1:4222"`
	// CredsFile is a NATS credentials file (JWT and NKey seed).
	CredsFile string `yaml:"creds_file" env:"CREDS_FILE"`
	// RPCPrefix comes before each service's subject: requests go to
	// <rpc_prefix>.<subject>.
	RPCPrefix string `yaml:"rpc_prefix" env:"RPC_PREFIX" default:"im.rpc"`
	// PushPrefix comes before node IDs: each node listens on
	// <push_prefix>.<node> for frames from moor routers.
	PushPrefix string `yaml:"push_prefix" env:"PUSH_PREFIX" default:"im.push"`
}

// Routes is the JetStream key-value bucket in which nodes record which
// device is connected where.
type Routes struct {
	Bucket   string `yaml:"bucket" env:"BUCKET" default:"moor_routes"`
	Replicas int    `yaml:"replicas" env:"REPLICAS" default:"1"`
	// TTL is the lease of a route; nodes refresh it every third.
	TTL time.Duration `yaml:"ttl" env:"TTL" default:"2m"`
}

// Connections tunes moor. Zero values select moor's defaults.
type Connections struct {
	IdleTimeout    time.Duration `yaml:"idle_timeout" env:"IDLE_TIMEOUT" default:"90s"`
	AuthTimeout    time.Duration `yaml:"auth_timeout" env:"AUTH_TIMEOUT" default:"10s"`
	WriteTimeout   time.Duration `yaml:"write_timeout" env:"WRITE_TIMEOUT" default:"10s"`
	HandlerTimeout time.Duration `yaml:"handler_timeout" env:"HANDLER_TIMEOUT" default:"30s"`
	MaxFrameBytes  int           `yaml:"max_frame_bytes" env:"MAX_FRAME_BYTES" default:"65536"`
	QueueSize      int           `yaml:"queue_size" env:"QUEUE_SIZE" default:"256"`
	MaxConcurrency int           `yaml:"max_concurrency" env:"MAX_CONCURRENCY"`
}

// Drain is how shutdown moves clients to other nodes.
type Drain struct {
	// Rate is how many connections per second are asked to reconnect. Zero
	// spreads them over 80% of the shutdown time left.
	Rate int `yaml:"rate" env:"RATE"`
	// Hint is the text of the Close frames, such as another address.
	Hint string `yaml:"hint" env:"HINT"`
}

// Service is a backend that answers the commands of one service ID.
type Service struct {
	// ID is the high 16 bits of the commands it answers, 1 to 65535.
	ID int `yaml:"id"`
	// Name labels metrics and logs.
	Name string `yaml:"name"`
	// Subject receives the requests, after the RPC prefix. Empty uses Name.
	Subject string `yaml:"subject"`
	// Timeout bounds each request; the default is 5s.
	Timeout time.Duration `yaml:"timeout"`
}

// DefaultServiceTimeout bounds a request to a service without a timeout.
const DefaultServiceTimeout = 5 * time.Second

// Limits protect backends from a single connection.
type Limits struct {
	// Rate is how many requests per second a session may send on average.
	// Zero turns the limit off.
	Rate float64 `yaml:"rate" env:"RATE" default:"20"`
	// Burst is how many it may send at once after a quiet period.
	Burst int `yaml:"burst" env:"BURST" default:"40"`
	// MaxSessions bounds the sessions whose buckets are remembered.
	MaxSessions int `yaml:"max_sessions" env:"MAX_SESSIONS" default:"1000000"`
}

// Ward is how pier hears of ward's events: from NATS JetStream, where ward
// publishes them, or from webhooks, or both.
type Ward struct {
	Events  Events  `yaml:"events" env:"EVENTS" reload:"restart"`
	Webhook Webhook `yaml:"webhook" env:"WEBHOOK"`
}

// Events consumes the events that ward publishes to JetStream, with its
// nats setting, on pier's NATS connection.
type Events struct {
	// Disabled stops consuming them, such as where ward publishes none.
	Disabled bool `yaml:"disabled" env:"DISABLED"`
	// Stream is ward's stream.
	Stream string `yaml:"stream" env:"STREAM" default:"WARD_EVENTS"`
	// SubjectPrefix is ward's nats.subject_prefix.
	SubjectPrefix string `yaml:"subject_prefix" env:"SUBJECT_PREFIX" default:"ward.events"`
	// Group names the durable consumer that pier's nodes share, so that one
	// of them acts on each event.
	Group string `yaml:"group" env:"GROUP" default:"pier"`
}

// Webhook receives ward's webhooks on a listener of its own, for a ward that
// does not publish to NATS.
type Webhook struct {
	// Address is the listener, such as :8080. Empty turns webhooks off.
	Address string `yaml:"address" env:"ADDRESS" reload:"restart"`
	// Path is where ward posts.
	Path string `yaml:"path" env:"PATH" default:"/hooks/ward" reload:"restart"`
	// Secrets verify the webhooks of every app, as ward showed them
	// (whsec_...): those of a webhook that takes several apps' events. List
	// the new one too while rotating.
	Secrets []string `yaml:"secrets" env:"SECRETS" secret:"true"`
	// AppSecrets verify the webhooks of one app each, by app ID.
	AppSecrets map[string][]string `yaml:"app_secrets" secret:"true"`
}

// Admin is the listener of probes, metrics and status.
type Admin struct {
	Address string `yaml:"address" env:"ADDRESS" default:"127.0.0.1:9901"`
	// AllowRemote serves /status to peers that are not on the loopback
	// interface. Probes and /metrics are always served.
	AllowRemote bool `yaml:"allow_remote" env:"ALLOW_REMOTE"`
	Disabled    bool `yaml:"disabled" env:"DISABLED"`
}

// Decode decodes a YAML document strictly. Unknown keys are errors, and so is
// a key without a value, which would otherwise leave the setting unset.
func Decode(data []byte, v any) error {
	var doc any
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return err
	}
	if err := errors.Join(nulls("", doc)...); err != nil {
		return err
	}
	return yaml.Unmarshal(data, v)
}

// nulls reports the keys and items of a document that have no value.
func nulls(path string, v any) []error {
	switch v := v.(type) {
	case nil:
		if path == "" {
			return []error{errors.New("the document is empty")}
		}
		return []error{errors.New(path + ": has no value; remove the key or set one")}
	case map[string]any:
		var list []error
		for _, k := range slices.Sorted(maps.Keys(v)) {
			p := k
			if path != "" {
				p = path + "." + k
			}
			list = append(list, nulls(p, v[k])...)
		}
		return list
	case []any:
		var list []error
		for i, item := range v {
			list = append(list, nulls(path+"["+strconv.Itoa(i)+"]", item)...)
		}
		return list
	}
	return nil
}

// NodeID returns the configured node ID, or one made from POD_NAME or the
// host name.
func (c *Config) NodeID(lookup func(string) (string, bool), hostname func() (string, error)) string {
	if c.Node != "" {
		return c.Node
	}
	if lookup == nil {
		lookup = os.LookupEnv
	}
	if hostname == nil {
		hostname = os.Hostname
	}
	name, _ := lookup("POD_NAME")
	if name == "" {
		name, _ = hostname()
	}
	if name == "" {
		name = "pier"
	}
	return Token(name)
}

// Token replaces every character that a NATS subject token cannot hold with
// '-'.
func Token(s string) string {
	return strings.Map(func(r rune) rune {
		if r <= ' ' || r == '.' || r == '*' || r == '>' || r > 0x7e {
			return '-'
		}
		return r
	}, s)
}

// ValidToken reports whether s is a non-empty NATS subject token.
func ValidToken(s string) bool { return s != "" && Token(s) == s }

// ValidSubject reports whether s is a NATS subject of literal tokens.
func ValidSubject(s string) bool {
	for t := range strings.SplitSeq(s, ".") {
		if !ValidToken(t) {
			return false
		}
	}
	return true
}

// SubjectOf returns the subject of the service: Subject, or Name.
func (s Service) SubjectOf() string {
	if s.Subject != "" {
		return s.Subject
	}
	return s.Name
}

// TimeoutOf returns the timeout of the service, or DefaultServiceTimeout.
func (s Service) TimeoutOf() time.Duration {
	if s.Timeout > 0 {
		return s.Timeout
	}
	return DefaultServiceTimeout
}
