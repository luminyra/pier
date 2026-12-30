// Package config is pier's configuration: its types, strict decoding and
// validation.
package config

import (
	"os"
	"strings"
	"time"

	"github.com/luminyra/codec/toml"
	discovery "github.com/luminyra/disc/consul"
	"github.com/luminyra/mint"
	"github.com/luminyra/obs/telemetry"
	"github.com/luminyra/seal"
	"github.com/luminyra/seal/workload"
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
	Node        string           `toml:"node" env:"NODE" reload:"restart"`
	Listen      Listen           `toml:"listen" env:"LISTEN" reload:"restart"`
	TLS         *mint.Config     `toml:"tls" reload:"restart"`
	Auth        Auth             `toml:"auth" env:"AUTH"`
	NATS        NATS             `toml:"nats" env:"NATS" reload:"restart"`
	Routes      Routes           `toml:"routes" env:"ROUTES" reload:"restart"`
	Connections Connections      `toml:"connections" env:"CONNECTIONS" reload:"restart"`
	Drain       Drain            `toml:"drain" env:"DRAIN" reload:"restart"`
	Services    []Service        `toml:"services"`
	Limits      Limits           `toml:"limits" env:"LIMITS"`
	Ward        Ward             `toml:"ward" env:"WARD"`
	Admin       Admin            `toml:"admin" env:"ADMIN" reload:"restart"`
	Log         sl.Config        `toml:"log" env:"LOG" reload:"restart"`
	Telemetry   telemetry.Config `toml:"telemetry" env:"TELEMETRY" reload:"restart"`
	Lifecycle   srv.Config       `toml:"lifecycle" env:"LIFECYCLE" reload:"restart"`
	// Discovery registers pier's WebSocket address in Consul while it is
	// ready, for the gateways and load balancers in front of it.
	Discovery discovery.ServiceConfig `toml:"discovery" env:"DISCOVERY" reload:"restart"`
	// Identity is pier's identity among the platform's services: the client
	// listeners serve mutual TLS with it, in place of tls, for a gateway in
	// front of pier, and pier reads ward's keys with it.
	Identity workload.Config `toml:"identity" env:"IDENTITY" reload:"restart"`
}

// Listen holds the client addresses. At least one is set.
type Listen struct {
	// TCP accepts raw TCP connections, with TLS when tls is set.
	TCP string `toml:"tcp" env:"TCP" default:":7000"`
	// WS serves WebSocket upgrades on every path, with TLS when tls is set.
	WS string `toml:"ws" env:"WS" default:":7001"`
	// AllowedOrigins are the Origin values of browsers allowed to upgrade,
	// such as https://app.example.com, or "*" for any. Requests without
	// an Origin, as native apps send, and same-origin requests are always
	// allowed.
	AllowedOrigins []string `toml:"allowed_origins" env:"ALLOWED_ORIGINS"`
	// TrustedProxies are the addresses and CIDR prefixes of gateways in
	// front of the WebSocket listener, such as quay. Of a request of
	// theirs, the Identity-Client-Ip header says which client it is of, and
	// one without it is refused. Of any other peer the header is ignored.
	TrustedProxies []string `toml:"trusted_proxies" env:"TRUSTED_PROXIES"`
}

// Auth verifies ward's access tokens with ward's SDK, and signs the identity
// that pier forwards.
type Auth struct {
	// Issuer is ward's issuer setting, its public URL and the tokens' iss.
	Issuer string `toml:"issuer" env:"ISSUER" required:"true" reload:"restart"`
	// Apps lists the IDs of the apps whose tokens are accepted, their aud.
	Apps []string `toml:"apps" env:"APPS" required:"true" reload:"restart"`
	// JWKSURL fetches ward's keys from another address than
	// <issuer>/.well-known/jwks.json, such as ward's address inside the
	// cluster. Empty uses the issuer's.
	JWKSURL string          `toml:"jwks_url" env:"JWKS_URL" reload:"restart"`
	JWKS    seal.JWKSConfig `toml:"jwks" env:"JWKS" reload:"restart"`
	Leeway  time.Duration   `toml:"leeway" env:"LEEWAY" default:"30s" reload:"restart"`
	// QueryParameter names the URL query parameter that may carry the token
	// of a WebSocket upgrade, for browsers, which cannot set headers.
	// "-" turns it off.
	QueryParameter string `toml:"query_parameter" env:"QUERY_PARAMETER" default:"-" reload:"restart"`
	// Identity signs the Identity-* headers of forwarded requests.
	Identity Identity `toml:"identity" env:"IDENTITY"`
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
	Secret string `toml:"secret" env:"SECRET" secret:"true"`
	// SecretFile holds the secret instead, read again on every reload.
	SecretFile string `toml:"secret_file" env:"SECRET_FILE"`
}

// NATS is the connection to the NATS cluster that carries requests, pushes
// and routes.
type NATS struct {
	URL string `toml:"url" env:"URL" default:"nats://127.0.0.1:4222" secret:"true"`
	// CredsFile is a NATS credentials file (JWT and NKey seed).
	CredsFile string `toml:"creds_file" env:"CREDS_FILE"`
	// RPCPrefix comes before each service's subject: requests go to
	// <rpc_prefix>.<subject>.
	RPCPrefix string `toml:"rpc_prefix" env:"RPC_PREFIX" default:"im.rpc"`
	// PushPrefix comes before node IDs: each node listens on
	// <push_prefix>.<node> for frames from moor routers.
	PushPrefix string `toml:"push_prefix" env:"PUSH_PREFIX" default:"im.push"`
}

// Routes is the JetStream key-value bucket in which nodes record which
// device is connected where.
type Routes struct {
	Bucket   string `toml:"bucket" env:"BUCKET" default:"moor_routes"`
	Replicas int    `toml:"replicas" env:"REPLICAS" default:"1"`
	// TTL is the lease of a route; nodes refresh it every third.
	TTL time.Duration `toml:"ttl" env:"TTL" default:"2m"`
}

// Connections tunes moor, where zero values select its defaults, and bounds
// how many connections there are, where zero is no limit.
type Connections struct {
	IdleTimeout    time.Duration `toml:"idle_timeout" env:"IDLE_TIMEOUT" default:"90s"`
	AuthTimeout    time.Duration `toml:"auth_timeout" env:"AUTH_TIMEOUT" default:"10s"`
	WriteTimeout   time.Duration `toml:"write_timeout" env:"WRITE_TIMEOUT" default:"10s"`
	HandlerTimeout time.Duration `toml:"handler_timeout" env:"HANDLER_TIMEOUT" default:"30s"`
	MaxFrameBytes  int           `toml:"max_frame_bytes" env:"MAX_FRAME_BYTES" default:"65536"`
	QueueSize      int           `toml:"queue_size" env:"QUEUE_SIZE" default:"256"`
	MaxConcurrency int           `toml:"max_concurrency" env:"MAX_CONCURRENCY"`
	// MaxTotal bounds the connections of this node, signed in or not.
	MaxTotal int `toml:"max_total" env:"MAX_TOTAL" default:"10000"`
	// MaxWaiting bounds the connections that have not signed in. A new one
	// beyond it takes the place of the one that waits longest.
	MaxWaiting int `toml:"max_waiting" env:"MAX_WAITING" default:"1000"`
	// MaxWaitingPerSource bounds the connections of one source that have
	// not signed in yet; there, too, the one that waits longest makes room.
	// A source is an IPv4 address or an IPv6 /64.
	MaxWaitingPerSource int `toml:"max_waiting_per_source" env:"MAX_WAITING_PER_SOURCE" default:"20"`
	// MaxWaitingPerNetwork bounds those of one IPv6 /56, which one home or
	// office commonly has.
	MaxWaitingPerNetwork int `toml:"max_waiting_per_network" env:"MAX_WAITING_PER_NETWORK" default:"60"`
	// MaxPerSource bounds the signed-in connections of one source, which
	// the many users behind one company or carrier share.
	MaxPerSource int `toml:"max_per_source" env:"MAX_PER_SOURCE" default:"200"`
	// MaxPerNetwork bounds the signed-in connections of one IPv6 /56.
	MaxPerNetwork int `toml:"max_per_network" env:"MAX_PER_NETWORK" default:"600"`
	// MaxPerUser bounds the connections of one user or machine of an app.
	MaxPerUser int `toml:"max_per_user" env:"MAX_PER_USER" default:"10"`
}

// Drain is how shutdown moves clients to other nodes.
type Drain struct {
	// Rate is how many connections per second are asked to reconnect. Zero
	// spreads them over 80% of the shutdown time left.
	Rate int `toml:"rate" env:"RATE"`
	// Hint is the text of the Close frames, such as another address.
	Hint string `toml:"hint" env:"HINT"`
}

// Service is a backend that answers the commands of one service ID.
type Service struct {
	// ID is the high 16 bits of the commands it answers, 1 to 65535.
	ID int `toml:"id"`
	// Name labels metrics and logs.
	Name string `toml:"name"`
	// Subject receives the requests, after the RPC prefix. Empty uses Name.
	Subject string `toml:"subject"`
	// Timeout bounds each request; the default is 5s.
	Timeout time.Duration `toml:"timeout"`
}

// DefaultServiceTimeout bounds a request to a service without a timeout.
const DefaultServiceTimeout = 5 * time.Second

// Limits protect backends from a single connection.
type Limits struct {
	// Rate is how many requests per second a session may send on average.
	// Zero turns the limit off.
	Rate float64 `json:"rate" toml:"rate" env:"RATE" default:"20"`
	// Burst is how many it may send at once after a quiet period.
	Burst int `json:"burst" toml:"burst" env:"BURST" default:"40"`
	// MaxSessions bounds the sessions whose buckets are remembered.
	MaxSessions int `json:"max_sessions" toml:"max_sessions" env:"MAX_SESSIONS" default:"1000000"`
}

// Ward is how pier hears of ward's events: from NATS JetStream, where ward
// publishes them, or from webhooks, or both.
type Ward struct {
	// TokenTTL is ward's tokens.access_ttl: for so long pier remembers what
	// ward ended, and refuses the tokens from before.
	TokenTTL time.Duration `toml:"token_ttl" env:"TOKEN_TTL" default:"15m" reload:"restart"`
	Events   Events        `toml:"events" env:"EVENTS" reload:"restart"`
	Webhook  Webhook       `toml:"webhook" env:"WEBHOOK"`
}

// Events consumes the events that ward publishes to JetStream, with its
// nats setting, on pier's NATS connection.
type Events struct {
	// Disabled stops consuming them, such as where ward publishes none.
	Disabled bool `toml:"disabled" env:"DISABLED"`
	// Stream is ward's stream.
	Stream string `toml:"stream" env:"STREAM" default:"WARD_EVENTS"`
	// SubjectPrefix is ward's nats.subject_prefix.
	SubjectPrefix string `toml:"subject_prefix" env:"SUBJECT_PREFIX" default:"ward.events"`
	// Group names the durable consumer that pier's nodes share, so that one
	// of them acts on each event.
	Group string `toml:"group" env:"GROUP" default:"pier"`
}

// Webhook receives ward's webhooks on a listener of its own, for a ward that
// does not publish to NATS.
type Webhook struct {
	// Address is the listener, such as :8080. Empty turns webhooks off.
	Address string `toml:"address" env:"ADDRESS" reload:"restart"`
	// Path is where ward posts.
	Path string `toml:"path" env:"PATH" default:"/hooks/ward" reload:"restart"`
	// Secrets verify the webhooks of every app, as ward showed them
	// (whsec_...): those of a webhook that takes several apps' events. List
	// the new one too while rotating.
	Secrets []string `toml:"secrets" env:"SECRETS" secret:"true"`
	// AppSecrets verify the webhooks of one app each, by app ID.
	AppSecrets map[string][]string `toml:"app_secrets" secret:"true"`
}

// Admin is the listener of probes, metrics and status.
type Admin struct {
	Address string `toml:"address" env:"ADDRESS" default:"127.0.0.1:9901"`
	// ConsoleApp enables the Ward-authenticated Deck status endpoint. It uses
	// a separate audience from the gateway's client connections.
	ConsoleApp  string `toml:"console_app" env:"CONSOLE_APP"`
	ConsoleRole string `toml:"console_role" env:"CONSOLE_ROLE" default:"pier.viewer"`
	// OperatorRole grants write and device access only on pier control.
	OperatorRole string `toml:"operator_role" env:"OPERATOR_ROLE" default:"pier.operator"`
	// AuditRetention is how long pier control keeps its audit log.
	AuditRetention time.Duration `toml:"audit_retention" env:"AUDIT_RETENTION" default:"2160h"`
	// AllowRemote serves /status to peers that are not on the loopback
	// interface. Probes and /metrics are always served.
	AllowRemote bool `toml:"allow_remote" env:"ALLOW_REMOTE"`
	Disabled    bool `toml:"disabled" env:"DISABLED"`
}

// Decode decodes a TOML document strictly: unknown keys are errors.
func Decode(data []byte, v any) error {
	return toml.Unmarshal(data, v)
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
