package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/luminyra/moor"
)

// TestClient runs the client against a moor node that stands in for pier.
func TestClient(t *testing.T) {
	tokens := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintln(w, "ada")
	}))
	defer tokens.Close()
	var reply func(req *moor.Request) error
	node := &moor.Server{
		ListenTCP: "127.0.0.1:0",
		Auth: moor.AuthFunc(func(_ context.Context, h moor.Handshake) (moor.Identity, error) {
			return moor.Identity{User: string(h.Credentials), Device: "cli"}, nil
		}),
		Handler: func(_ context.Context, req *moor.Request) error { return reply(req) },
	}
	if err := node.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	addr := node.TCPAddr().String()

	reply = func(req *moor.Request) error {
		req.Conn.Send(moor.Frame{Kind: moor.KindPush, Command: 1<<16 | 0x8001, Payload: append([]byte("ada: "), req.Payload...)})
		return req.Reply([]byte("sent"))
	}
	if err := run(addr, tokens.URL, "hi"); err != nil {
		t.Fatal(err)
	}
	reply = func(req *moor.Request) error { return req.Fail([]byte(`{"code":"NOT_FOUND"}`)) }
	if err := run(addr, tokens.URL, "hi"); err != nil {
		t.Fatal(err)
	}
	reply = func(req *moor.Request) error { req.Conn.Close(moor.Reason(500), "session ended"); return nil }
	if err := run(addr, tokens.URL, "hi"); err == nil || !strings.Contains(err.Error(), "session ended") {
		t.Fatalf("closed: %v", err)
	}
	if err := run(addr, tokens.URL+"/missing\x7f", "hi"); err == nil {
		t.Fatal("bad token URL")
	}
}
