package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"

	"github.com/luminyra/moor"
	"github.com/luminyra/seal"
)

// Identity.Attrs keys of a connection.
const (
	// AttrApp is the app ID that the token was issued for, its aud claim.
	AttrApp = "app"
	// AttrUser is the user ID, the token's sub claim, as backends see it
	// in the Pier-User header.
	AttrUser = "user"
)

// UserKey is the Identity.User of a connection: the app and the user,
// "<app>:<user>". ward lets several apps share one pool of users, so the
// same user signs in to each of them; keying connections and routes by the
// app as well keeps one app's pushes, kicks and devices away from another's.
// Backends target UserKey(app, user) to push to or kick a user's devices.
// An app ID holds no ':', so the first one ends it.
func UserKey(app, user string) string { return app + ":" + user }

// TokenVerifier checks an access token, as *seal.Verifier does.
type TokenVerifier interface {
	Verify(ctx context.Context, token string) (*seal.Claims, error)
}

// Auth establishes the identity of a connection from a ward access token:
// the payload of an Auth or Refresh frame, or, for a WebSocket upgrade, an
// Authorization bearer header or a query parameter.
type Auth struct {
	Verifier TokenVerifier
	// Audience lists the accepted app IDs; the first that the token names
	// becomes the identity's app.
	Audience []string
	// QueryParameter names the query parameter of a WebSocket upgrade that
	// may carry the token. Empty reads none.
	QueryParameter string
}

var (
	errNoToken    = errors.New("pier: no access token")
	errNoDevice   = errors.New("pier: the token names no session or device")
	errBadClaims  = errors.New("pier: malformed device_id, sid or platform claim")
	errNoAudience = errors.New("pier: the token names none of the accepted apps")
)

// Authenticate implements moor.Authenticator.
func (a *Auth) Authenticate(ctx context.Context, h moor.Handshake) (moor.Identity, error) {
	token := string(h.Credentials)
	if h.Credentials == nil && h.Request != nil {
		var ok bool
		if token, ok = strings.CutPrefix(h.Request.Header.Get("Authorization"), "Bearer "); !ok {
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
	claims, err := a.Verifier.Verify(ctx, token)
	if err != nil {
		return moor.Identity{}, authError(err)
	}
	id, err := a.identity(claims)
	if err != nil {
		return moor.Identity{}, authError(err)
	}
	// On a refresh moor compares the user, which names the app, the
	// device, platform and session.
	return id, nil
}

// identity maps ward's claims: the app and sub make the user (UserKey), sid
// the session, device_id
// the device, or the session when the client named no device, as browsers
// do, and platform the platform, empty when the client named none.
func (a *Auth) identity(c *seal.Claims) (moor.Identity, error) {
	var session, device, platform string
	for name, field := range map[string]*string{"sid": &session, "device_id": &device, "platform": &platform} {
		if raw, ok := c.Raw[name]; ok && json.Unmarshal(raw, field) != nil {
			return moor.Identity{}, errBadClaims
		}
	}
	if device == "" {
		device = session
	}
	if device == "" {
		return moor.Identity{}, errNoDevice
	}
	app := ""
	for _, aud := range c.Audience {
		if slices.Contains(a.Audience, aud) {
			app = aud
			break
		}
	}
	if app == "" {
		return moor.Identity{}, errNoAudience
	}
	return moor.Identity{
		User:     UserKey(app, c.Subject),
		Device:   device,
		Session:  session,
		Platform: platform,
		Expires:  c.ExpiresAt,
		Attrs:    map[string]string{AttrApp: app, AttrUser: c.Subject},
	}, nil
}
