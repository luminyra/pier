package gateway

import (
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/luminyra/moor"
	pier "github.com/luminyra/pier/api"
	"github.com/luminyra/seal"
	"github.com/luminyra/seal/pass"
	ward "github.com/luminyra/ward/sdk/go"
)

// Authenticator checks a Bearer authorization value and returns a context
// that carries who it is of, for ward.FromContext, and the token's claims,
// for seal.FromContext, as *ward.Verifier does.
type Authenticator interface {
	Authenticate(ctx context.Context, authorization string) (context.Context, error)
}

// Auth establishes the identity of a connection from a ward access token:
// the payload of an Auth or Refresh frame, or, for a WebSocket upgrade, an
// Authorization bearer header or a query parameter.
//
// The connection's moor identity is keyed by app and user (pier.UserKey);
// its Attrs are the Identity-* headers of seal/pass, unsigned, which the
// gateway writes, signed, into every request it forwards.
type Auth struct {
	Verifier Authenticator
	// Ended, when set, has the tokens refused of sessions that ward ended and
	// of users that it disabled or deleted, which are good until they expire.
	Ended *ward.Ended
	// Apps lists the accepted app IDs.
	Apps []string
	// QueryParameter names the query parameter of a WebSocket upgrade that
	// may carry the token. Empty reads none.
	QueryParameter string
}

var (
	errNoToken    = errors.New("pier: no access token")
	errNoDevice   = errors.New("pier: the token names no session or device")
	errNoAudience = errors.New("pier: the token is for none of the accepted apps")
)

// Authenticate implements moor.Authenticator.
func (a *Auth) Authenticate(ctx context.Context, h moor.Handshake) (moor.Identity, error) {
	token := string(h.Credentials)
	if h.Credentials == nil && h.Request != nil {
		var ok bool
		if token, ok = bearer(h.Request.Header.Get("Authorization")); !ok {
			if a.QueryParameter != "" {
				token = h.Request.URL.Query().Get(a.QueryParameter)
			}
			if token == "" {
				return moor.Identity{}, moor.ErrNoCredentials
			}
		}
	}
	if token == "" {
		return moor.Identity{}, authError(errNoToken)
	}
	verified, err := a.Verifier.Authenticate(ctx, "Bearer "+token)
	if err != nil {
		return moor.Identity{}, authError(err)
	}
	who, ok := ward.FromContext(verified)
	claims, _ := seal.FromContext(verified)
	if !ok || claims == nil {
		return moor.Identity{}, authError(seal.ErrUnauthenticated)
	}
	if err := a.Ended.Check(who); err != nil {
		return moor.Identity{}, authError(err)
	}
	// On a refresh moor compares the user, which names the app, the
	// device, platform and session.
	return a.identity(who, claims)
}

// identity maps ward's identity: the app and user make moor's user, the
// session its session, and the device, which is the session for a client
// that named none, as browsers do, its device.
func (a *Auth) identity(who ward.Identity, claims *seal.Claims) (moor.Identity, error) {
	if !slices.Contains(a.Apps, who.AppID) {
		return moor.Identity{}, authError(errNoAudience)
	}
	if who.DeviceID == "" {
		return moor.Identity{}, authError(errNoDevice)
	}
	who.AuthMethod = "jwt"
	attrs := map[string]string{}
	if err := pass.Write(pass.MapCarrier(attrs), who.Pass()); err != nil {
		return moor.Identity{}, authError(err)
	}
	return moor.Identity{
		User:     pier.UserKey(who.AppID, who.UserID),
		Device:   who.DeviceID,
		Session:  who.SessionID,
		Platform: who.Platform,
		Expires:  claims.ExpiresAt,
		Attrs:    attrs,
	}, nil
}

// bearer returns the token of a Bearer authorization, whose scheme is
// case-insensitive (RFC 9110).
func bearer(authorization string) (string, bool) {
	scheme, token, ok := strings.Cut(authorization, " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return "", false
	}
	return token, true
}
