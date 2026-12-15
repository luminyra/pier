package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/moor"
	"github.com/luminyra/pier/internal/app"
	"github.com/luminyra/pier/internal/testclient"
	"github.com/nats-io/nats-server/v2/server"
)

// TestQuickStart runs the backend with pier, as the README's quick start does.
func TestQuickStart(t *testing.T) {
	ns, err := server.NewServer(&server.Options{Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), NoLog: true, NoSigs: true})
	if err != nil {
		t.Fatal(err)
	}
	go ns.Start()
	if !ns.ReadyForConnections(10 * time.Second) {
		t.Fatal("NATS did not start")
	}
	defer ns.Shutdown()

	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	listen := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	backend := make(chan error, 1)
	go func() { backend <- run(ctx, ns.ClientURL(), listen, "https://ward.example", "demo") }()

	path := filepath.Join(t.TempDir(), "pier.toml")
	config := fmt.Sprintf("listen = { tcp = \"127.0.0.1:0\", ws = \"\" }\nadmin = { disabled = true }\nauth = { issuer = \"https://ward.example\", apps = [\"demo\"], jwks_url = \"http://%s/.well-known/jwks.json\" }\nward = { events = { disabled = true } }\nnats = { url = %q }\nservices = [{ id = 1, name = \"chat\" }]\n", listen, ns.ClientURL())
	if err := os.WriteFile(path, []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	started := make(chan map[string]net.Addr, 1)
	pier := make(chan error, 1)
	go func() {
		pier <- app.Run(ctx, []string{"-config", path}, app.Options{Log: io.Discard, Lookup: func(string) (string, bool) { return "", false },
			Started: func(a map[string]net.Addr) { started <- a }})
	}()
	var addrs map[string]net.Addr
	select {
	case addrs = <-started:
	case err := <-pier:
		t.Fatal(err)
	}

	var token string
	for deadline := time.Now().Add(10 * time.Second); token == ""; time.Sleep(20 * time.Millisecond) {
		code, body, err := get(t, "http://"+listen+"/token?user=ada&device=cli&platform=macos")
		if err == nil && code == http.StatusOK {
			token = strings.TrimSpace(body)
		}
		if time.Now().After(deadline) {
			t.Fatalf("no token: %v", err)
		}
	}
	if code, _, err := get(t, "http://"+listen+"/token"); err != nil || code != http.StatusBadRequest {
		t.Fatalf("token without user: %d %v", code, err)
	}
	c, err := testclient.TCP(t.Context(), addrs["tcp"].String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Discard()
	if err := c.Auth(token); err != nil {
		t.Fatal(err)
	}
	// The responder may not have subscribed yet.
	var f moor.Frame
	var pushes []moor.Frame // a push may come before the response
	keep := func(f moor.Frame) { pushes = append(pushes, f) }
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if f, err = c.Call(moor.KindRequest, commandSend, 1, []byte("hi"), keep); err != nil {
			t.Fatal(err)
		}
		if f.Flags == 0 || time.Now().After(deadline) {
			break
		}
	}
	if string(f.Payload) != "sent" {
		t.Fatalf("response %q", f.Payload)
	}
	if len(pushes) == 0 {
		push, err := c.Next(moor.KindPush)
		if err != nil {
			t.Fatal(err)
		}
		pushes = append(pushes, push)
	}
	if push := pushes[0]; push.Command != commandMessage || string(push.Payload) != "ada: hi" {
		t.Fatalf("push %+v", push)
	}
	for command, want := range map[uint32]string{commandSend: "INVALID_ARGUMENT", 1<<16 | 9: "UNIMPLEMENTED"} {
		f, err := c.Call(moor.KindRequest, command, 2, nil, nil)
		if err != nil || !strings.Contains(string(f.Payload), want) {
			t.Fatalf("%#x: %q %v", command, f.Payload, err)
		}
	}
	cancel()
	if err := <-backend; err != nil {
		t.Fatal(err)
	}
	if err := <-pier; err != nil {
		t.Fatal(err)
	}
}

// get returns the status and body of a GET of url.
func get(t *testing.T, url string) (int, string, error) {
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	if err != nil {
		return 0, "", err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer func() {
		if err := resp.Body.Close(); err != nil {
			t.Error(err)
		}
	}()
	b, err := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b), err
}
