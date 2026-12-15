package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCommands(t *testing.T) {
	env := func(string) (string, bool) { return "", false }
	var out bytes.Buffer
	if err := run(context.Background(), []string{"version"}, &out, env); err != nil || strings.TrimSpace(out.String()) == "" {
		t.Fatalf("version: %q %v", out.String(), err)
	}

	path := filepath.Join(t.TempDir(), "pier.toml")
	good := "node = \"pier-0\"\nauth = { issuer = \"https://ward.test\", apps = [\"app\"], jwks_url = \"https://ward.test/jwks\" }\nservices = [{ id = 1, name = \"chat\" }]\n"
	if err := os.WriteFile(path, []byte(good), 0o600); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if err := run(context.Background(), []string{"check", "-config", path}, &out, env); err != nil || out.String() != "configuration ok: node pier-0, 1 services\n" {
		t.Fatalf("check: %q %v", out.String(), err)
	}
	if err := os.WriteFile(path, []byte("node = \"a.b\"\n"+good[len("node = \"pier-0\"\n"):]), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := run(context.Background(), []string{"check", "-config", path}, &out, env); err == nil || !strings.Contains(err.Error(), "node") {
		t.Fatalf("bad check: %v", err)
	}
	if err := run(context.Background(), []string{"check", "-h"}, &out, env); !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("help: %v", err)
	}
	// The example configuration, also as the compose file overrides it.
	compose := map[string]string{"PIER_LISTEN_TCP": ":7000", "PIER_ADMIN_ADDRESS": ":9901", "PIER_NATS_URL": "nats://nats:4222",
		"PIER_AUTH_JWKS_URL": "http://host.docker.internal:9000/.well-known/jwks.json"}
	for _, lookup := range []func(string) (string, bool){env, func(k string) (string, bool) { v, ok := compose[k]; return v, ok }} {
		out.Reset()
		if err := run(context.Background(), []string{"check", "-config", "../../examples/pier.toml"}, &out, lookup); err != nil {
			t.Fatalf("example: %v", err)
		}
	}
	// Serving with an invalid configuration fails before it listens.
	if err := run(context.Background(), []string{"-config", path}, &out, env); err == nil {
		t.Fatal("served an invalid configuration")
	}
}
