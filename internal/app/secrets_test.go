package app_test

import (
	"context"
	"io"
	"testing"

	"github.com/luminyra/codec/toml"
	"github.com/luminyra/conf/conftest"
	"github.com/luminyra/pier/internal/app"
	pierconfig "github.com/luminyra/pier/internal/config"
)

// No secret of the configuration shows in the log or in an error, whether it
// is right, malformed or of the wrong type.
func TestHidesSecrets(t *testing.T) {
	noVars := func(string) (string, bool) { return "", false }
	program, _ := app.Program(noVars)
	conftest.HidesSecrets(t, conftest.Secrets[pierconfig.Config]{
		Program: program,
		Encode:  toml.Marshal,
		Config: `
listen = { tcp = "127.0.0.1:0", ws = "127.0.0.1:0" }
admin.address = "127.0.0.1:0"
auth = { issuer = "https://ward.test", apps = ["app-1"], identity.secret = "BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwc=" }
nats.url = "nats://nats:hunter2@127.0.0.1:1"
ward.webhook = { address = "127.0.0.1:0", secrets = ["whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw"], app_secrets.app-1 = ["whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw"] }
`,
		Run: func(ctx context.Context, args []string, out io.Writer) error {
			return app.Run(ctx, args, app.Options{Log: out, Lookup: noVars})
		},
	})
}
