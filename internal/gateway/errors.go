package gateway

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/luminyra/dove"
	"github.com/luminyra/errs"
	"github.com/luminyra/seal"
)

// Error codes that pier answers with. Backends send codes of their own.
const (
	CodeUnknownService = "PIER_UNKNOWN_SERVICE"
	CodeUnknownCommand = "PIER_UNKNOWN_COMMAND"
	CodeBadRequest     = "PIER_BAD_REQUEST"
	CodeRateLimited    = "PIER_RATE_LIMITED"
	CodeUnavailable    = "PIER_UNAVAILABLE"
	CodeTimeout        = "PIER_TIMEOUT"
	CodeTooLarge       = "PIER_TOO_LARGE"
	CodeUnauthorized   = "PIER_UNAUTHORIZED"
	// CodeInternal is the code of an error that names none, such as a
	// backend's error without a code.
	CodeInternal = "INTERNAL"
)

// codeOK labels successful requests in metrics.
const codeOK = "OK"

func coded(code, msg string) error { return errs.New(msg, errs.Code.Attr(code)) }

// ErrorPayload is the payload of a failed Response: a JSON object with the
// error's code and, when the error carries one, its public message.
//
//	{"code":"NOT_FOUND","message":"No such chat."}
func ErrorPayload(err error) []byte {
	code, message := Describe(err)
	b, _ := json.Marshal(struct {
		Code    string `json:"code"`
		Message string `json:"message,omitempty"`
	}{code, message})
	return b
}

// Describe returns the outermost errs.Code of err, or INTERNAL, and its
// outermost errs.Public message.
func Describe(err error) (code, message string) {
	code, _ = errs.Code.Outer(err)
	if code == "" {
		code = CodeInternal
	}
	message, _ = errs.Public.Outer(err)
	return code, message
}

// forwardError maps the error of a forwarded request to what the client
// sees: the backend's own code and public message, or one of pier's.
func forwardError(err error) error {
	switch {
	case errors.Is(err, dove.ErrTooLarge):
		return errs.Wrap(err, "pier: request or reply too large", errs.Code.Attr(CodeTooLarge))
	case errors.Is(err, dove.ErrRemote):
		if _, ok := errs.Code.Outer(err); ok {
			return err
		}
		return errs.Wrap(err, "pier: backend failed", errs.Code.Attr(CodeInternal))
	case errors.Is(err, context.DeadlineExceeded):
		return errs.Wrap(err, "pier: backend did not answer in time", errs.Code.Attr(CodeTimeout))
	default:
		// No responders, a closed connection to NATS, or a node shutting
		// down: the client may try again.
		return errs.Wrap(err, "pier: backend unavailable", errs.Code.Attr(CodeUnavailable))
	}
}

// authError gives an authentication failure the code a failed refresh
// answers with, keeping its cause and HTTP status.
func authError(err error) error {
	if errors.Is(err, seal.ErrKeysUnavailable) {
		return errs.Wrap(err, "pier: token keys unavailable", errs.Code.Attr(CodeUnavailable))
	}
	return errs.Wrap(err, "pier: invalid token", errs.Code.Attr(CodeUnauthorized))
}
