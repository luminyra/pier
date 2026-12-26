// Package pier is the contract between pier, the long-connection gateway of
// an instant messaging platform, and the services behind it on NATS: how
// commands name services and methods, the subjects and bucket pier uses by
// default, the headers of a forwarded request, the key of a user's
// connections, and the error payload and close reasons that clients see.
//
// It imports nothing but the standard library, so that any backend or client
// tool can speak to pier without pier's dependencies.
//
// The caller of a forwarded request is not in these headers: pier writes it
// in the Identity-* headers of github.com/luminyra/seal/pass, signed when pier
// has an identity secret, which a backend reads with the ward SDK's
// Verifier.ReadIdentity, or with pass.Read where NATS permissions alone keep
// others from the request subjects.
package pier

import (
	"encoding/json"
	"errors"
	"strconv"
	"strings"
)

// The defaults of pier's NATS settings, which backends share with it.
const (
	// DefaultRPCPrefix comes before a service's subject: pier sends the
	// requests of service chat to im.rpc.chat (nats.rpc_prefix).
	DefaultRPCPrefix = "im.rpc"
	// DefaultPushPrefix comes before a node's ID in the subject on which
	// the node receives pushes (nats.push_prefix), as moor's routers
	// publish them.
	DefaultPushPrefix = "im.push"
	// DefaultRoutesBucket is the JetStream key-value bucket in which nodes
	// record which device is connected where (routes.bucket).
	DefaultRoutesBucket = "moor_routes"
)

// A command is 32 bits: the high 16 name a service, the low 16 one of its
// methods. Service 0 is pier's own.

// Service returns the service of a command, its high 16 bits.
func Service(command uint32) uint16 { return uint16(command >> 16) }

// Method returns the method of a command, its low 16 bits.
func Method(command uint32) uint16 { return uint16(command & 0xffff) }

// Command returns the command of a service's method.
func Command(service, method uint16) uint32 { return uint32(service)<<16 | uint32(method) }

// CommandSetBackground is pier's own command that records whether the app is
// in the background: its payload is one byte, 1 for background and 0 for
// foreground, and its response is empty.
const CommandSetBackground uint32 = 0x0000_0001

// UserKey is the key of a user's connections and routes: the app and the
// user, "<app>:<user>". Backends push to, kick and look up a user's devices
// by it, never by the bare user ID, so that apps sharing one pool of users
// stay apart. An app ID holds no ':', so the first one ends it.
func UserKey(app, user string) string { return app + ":" + user }

// SplitUserKey returns the app and the user of a key that UserKey made, and
// false when key holds no ':'.
func SplitUserKey(key string) (app, user string, ok bool) { return strings.Cut(key, ":") }

// The headers of a request that pier forwards, besides the Identity-*
// headers of its caller and the W3C trace context. Values are decimal where
// they are numbers.
const (
	// HeaderCommand holds the full 32-bit command.
	HeaderCommand = "Pier-Command"
	// HeaderMethod holds its low 16 bits.
	HeaderMethod = "Pier-Method"
	// HeaderRequestID identifies the request, and is its message ID too.
	HeaderRequestID = "Pier-Request-Id"
	// HeaderNode names the pier node that holds the connection.
	HeaderNode = "Pier-Node"
	// HeaderTransport is tcp or ws.
	HeaderTransport = "Pier-Transport"
)

// Request is what pier tells a backend of a forwarded request, besides who
// sent it.
type Request struct {
	// Command is the client's command.
	Command uint32
	// ID identifies the request.
	ID string
	// Node is the pier node that holds the connection.
	Node string
	// Transport is tcp or ws.
	Transport string
}

// Service returns the service of the request's command.
func (r Request) Service() uint16 { return Service(r.Command) }

// Method returns the method of the request's command.
func (r Request) Method() uint16 { return Method(r.Command) }

// Write sets the request's headers in headers, such as those of a dove
// message. Empty fields are left out.
func (r Request) Write(headers map[string]string) {
	headers[HeaderCommand] = strconv.FormatUint(uint64(r.Command), 10)
	headers[HeaderMethod] = strconv.Itoa(int(r.Method()))
	set(headers, HeaderRequestID, r.ID)
	set(headers, HeaderNode, r.Node)
	set(headers, HeaderTransport, r.Transport)
}

func set(headers map[string]string, name, value string) {
	if value != "" {
		headers[name] = value
	}
}

// ErrNoCommand reports headers without a valid Pier-Command, or with a
// Pier-Method that disagrees with it.
var ErrNoCommand = errors.New("pier: no valid Pier-Command header")

// ReadRequest returns the request that headers describe. The command is
// required; a Pier-Method, when present, must be its low 16 bits.
func ReadRequest(headers map[string]string) (Request, error) {
	command, err := strconv.ParseUint(headers[HeaderCommand], 10, 32)
	if err != nil {
		return Request{}, ErrNoCommand
	}
	r := Request{
		Command: uint32(command), ID: headers[HeaderRequestID],
		Node: headers[HeaderNode], Transport: headers[HeaderTransport],
	}
	if m, ok := headers[HeaderMethod]; ok && m != strconv.Itoa(int(r.Method())) {
		return Request{}, ErrNoCommand
	}
	return r, nil
}

// The error codes of pier itself. Backends answer with codes of their own.
const (
	// CodeUnknownService: no service has the command's high 16 bits.
	CodeUnknownService = "PIER_UNKNOWN_SERVICE"
	// CodeUnknownCommand: service 0 has no such method.
	CodeUnknownCommand = "PIER_UNKNOWN_COMMAND"
	// CodeBadRequest: the payload of a service 0 command is malformed.
	CodeBadRequest = "PIER_BAD_REQUEST"
	// CodeRateLimited: the session sent too many requests.
	CodeRateLimited = "PIER_RATE_LIMITED"
	// CodeUnavailable: no instance of the service answers, or NATS is
	// unreachable; retry with backoff.
	CodeUnavailable = "PIER_UNAVAILABLE"
	// CodeTimeout: the service did not answer in time, and may still have
	// done what was asked.
	CodeTimeout = "PIER_TIMEOUT"
	// CodeTooLarge: the request or the reply is larger than NATS carries, or
	// the reply larger than connections.max_frame_bytes: ask for less.
	CodeTooLarge = "PIER_TOO_LARGE"
	// CodeUnauthorized: the token of a Refresh frame is invalid.
	CodeUnauthorized = "PIER_UNAUTHORIZED"
	// CodeInternal: the backend failed without saying how.
	CodeInternal = "INTERNAL"
)

// Error is the payload of a failed Response, a JSON object:
//
//	{"code":"LARK_NOT_MEMBER","message":"You are not a member of this conversation."}
//
// Code is always set; Message only when the backend gave one meant for end
// users.
type Error struct {
	Code    string `json:"code"`
	Message string `json:"message,omitempty"`
}

// Error returns the code, and the message after it when there is one.
func (e *Error) Error() string {
	if e.Message == "" {
		return e.Code
	}
	return e.Code + ": " + e.Message
}

// Payload returns the JSON payload of e.
func (e *Error) Payload() []byte {
	b, _ := json.Marshal(e) //nolint:errchkjson // two string fields: Marshal cannot fail
	return b
}

// ParseError decodes the payload of a failed Response. A payload without a
// code is an error.
func ParseError(payload []byte) (*Error, error) {
	var e Error
	if err := json.Unmarshal(payload, &e); err != nil {
		return nil, err
	}
	if e.Code == "" {
		return nil, errors.New("pier: error payload without a code")
	}
	return &e, nil
}

// The reasons of the Close frames that pier sends when ward ends what a
// connection stands for. They are application reasons from 500 to 999,
// after which a client does not reconnect on its own but signs in again.
const (
	// ReasonSessionEnded closes the connections of a session that ward
	// ended; the text is "session ended: " and ward's reason, such as
	// logout or password_changed.
	ReasonSessionEnded uint16 = 500
	// ReasonUserDeleted closes every connection of a deleted user or machine.
	ReasonUserDeleted uint16 = 501
	// ReasonUserDisabled closes every connection of a disabled user or machine.
	ReasonUserDisabled uint16 = 502
)
