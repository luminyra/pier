// Command client connects to pier over TCP with a token from the example
// backend, sends one message and prints what comes back.
//
//	go run ./examples/client -text 'hello'
package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/luminyra/moor"
	pier "github.com/luminyra/pier/api"
)

var commandSend = pier.Command(1, 1) // service 1, method 1

func main() {
	addr := flag.String("addr", "127.0.0.1:7000", "pier's TCP address")
	tokens := flag.String("token-url", "http://127.0.0.1:9000/token?user=ada&device=cli&platform=macos", "where to get a token")
	text := flag.String("text", "hello", "the message to send")
	flag.Parse()
	if err := run(context.Background(), *addr, *tokens, *text); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, addr, tokens, text string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, tokens, nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	body, err := io.ReadAll(resp.Body)
	if closeErr := resp.Body.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return fmt.Errorf("token: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("token: %s %s", resp.Status, body)
	}
	dialer := net.Dialer{Timeout: 5 * time.Second}
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return err
	}
	// The exchange is over, or failed already, by the time conn closes.
	defer func() { _ = conn.Close() }()
	r := bufio.NewReader(conn)
	send := func(f moor.Frame) error {
		_, err := conn.Write(moor.AppendFrame(nil, f))
		return err
	}
	if err := send(moor.Frame{Kind: moor.KindAuth, ID: 1, Payload: []byte(strings.TrimSpace(string(body)))}); err != nil {
		return err
	}
	if err := send(moor.Frame{Kind: moor.KindRequest, Command: commandSend, ID: 2, Payload: []byte(text)}); err != nil {
		return err
	}
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	for seen := 0; seen < 2; {
		f, err := moor.ReadFrame(r, 1<<20)
		if err != nil {
			return err
		}
		switch f.Kind {
		case moor.KindAuthOK:
			w, _ := moor.ParseWelcome(f.Payload)
			fmt.Printf("connected, session %s, ping every %s\n", w.Session, time.Duration(w.IdleTimeout)*time.Millisecond/3)
		case moor.KindResponse:
			seen++
			if f.Flags&moor.FlagError != 0 {
				fmt.Printf("error: %s\n", f.Payload)
				return nil
			}
			fmt.Printf("response: %s\n", f.Payload)
		case moor.KindPush:
			seen++
			fmt.Printf("push %#x: %s\n", f.Command, f.Payload)
		case moor.KindClose:
			reason, text := moor.ParseClose(f.Payload)
			return fmt.Errorf("closed: %s %s", reason, text)
		}
	}
	return send(moor.CloseFrame(moor.ReasonNormal, "bye"))
}
