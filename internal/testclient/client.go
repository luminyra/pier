// Package testclient is a minimal pier client for tests: it speaks moor's
// frames over TCP or WebSocket.
package testclient

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/luminyra/moor"
	"github.com/luminyra/trans/ws"
)

// Client is one connection.
type Client struct {
	tcp    net.Conn
	reader *bufio.Reader
	web    *ws.Conn
	// Welcome is the AuthOK payload, once authenticated.
	Welcome moor.Welcome
}

// TCP connects to addr without authenticating.
func TCP(ctx context.Context, addr string) (*Client, error) {
	d := net.Dialer{Timeout: 5 * time.Second}
	c, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	return &Client{tcp: c, reader: bufio.NewReader(c)}, nil
}

// WS connects to url with the header, without sending an Auth frame. The
// status is that of the server's response, 0 when there was none.
func WS(ctx context.Context, url string, header http.Header) (*Client, int, error) {
	return dial(ctx, ws.Dialer{Header: header}, url)
}

// WSS is WS for a wss URL, without verifying the server's certificate.
func WSS(ctx context.Context, url string, header http.Header) (*Client, int, error) {
	// Tests dial servers with their own self-signed certificates.
	insecure := &tls.Config{InsecureSkipVerify: true} //nolint:gosec // see above
	return dial(ctx, ws.Dialer{Header: header, TLSConfig: insecure}, url)
}

func dial(ctx context.Context, d ws.Dialer, url string) (*Client, int, error) {
	c, resp, err := d.Dial(ctx, url)
	status := 0
	if resp != nil {
		status = resp.StatusCode
		// The dialer has read the body already: closing it cannot fail.
		_ = resp.Body.Close()
	}
	if err != nil {
		return nil, status, err
	}
	return &Client{web: c}, status, nil
}

// Send writes a frame.
func (c *Client) Send(f moor.Frame) error {
	b := moor.AppendFrame(nil, f)
	if c.web != nil {
		return c.web.WriteMessage(ws.Binary, b)
	}
	_ = c.tcp.SetWriteDeadline(time.Now().Add(5 * time.Second))
	_, err := c.tcp.Write(b)
	return err
}

// Read reads the next frame, waiting at most 5 seconds.
func (c *Client) Read() (moor.Frame, error) {
	deadline := time.Now().Add(5 * time.Second)
	if c.web != nil {
		_ = c.web.SetReadDeadline(deadline)
		_, b, err := c.web.ReadMessage()
		if err != nil {
			return moor.Frame{}, err
		}
		return moor.ParseFrame(b)
	}
	_ = c.tcp.SetReadDeadline(deadline)
	return moor.ReadFrame(c.reader, 16<<20)
}

// Auth sends an Auth frame with token, unless token is empty, and waits for
// AuthOK. A Close frame fails with its reason.
func (c *Client) Auth(token string) error {
	if token != "" {
		if err := c.Send(moor.Frame{Kind: moor.KindAuth, ID: 1, Payload: []byte(token)}); err != nil {
			return err
		}
	}
	f, err := c.Read()
	if err != nil {
		return err
	}
	switch f.Kind {
	case moor.KindAuthOK:
		c.Welcome, err = moor.ParseWelcome(f.Payload)
		return err
	case moor.KindClose:
		reason, text := moor.ParseClose(f.Payload)
		return &Closed{Reason: reason, Text: text}
	}
	return fmt.Errorf("unexpected %s frame", f.Kind)
}

// Closed is a Close frame that the server sent.
type Closed struct {
	Reason moor.Reason
	Text   string
}

func (c *Closed) Error() string { return fmt.Sprintf("closed: %s: %s", c.Reason, c.Text) }

// Call sends a request and returns the Response of the same ID, skipping
// other frames, which it passes to skipped when set.
func (c *Client) Call(kind moor.Kind, command, id uint32, payload []byte, skipped func(moor.Frame)) (moor.Frame, error) {
	if err := c.Send(moor.Frame{Kind: kind, Command: command, ID: id, Payload: payload}); err != nil {
		return moor.Frame{}, err
	}
	for {
		f, err := c.Read()
		if err != nil {
			return f, err
		}
		if f.Kind == moor.KindResponse && f.ID == id {
			return f, nil
		}
		if f.Kind == moor.KindClose {
			reason, text := moor.ParseClose(f.Payload)
			return f, &Closed{Reason: reason, Text: text}
		}
		if skipped != nil {
			skipped(f)
		}
	}
}

// Next returns the next frame of kind, skipping others. A Close frame
// fails with its reason unless kind is Close.
func (c *Client) Next(kind moor.Kind) (moor.Frame, error) {
	for {
		f, err := c.Read()
		if err != nil {
			return f, err
		}
		if f.Kind == kind {
			return f, nil
		}
		if f.Kind == moor.KindClose {
			reason, text := moor.ParseClose(f.Payload)
			return f, &Closed{Reason: reason, Text: text}
		}
	}
}

// Close closes the connection.
func (c *Client) Close() error {
	if c.web != nil {
		return c.web.Close()
	}
	return c.tcp.Close()
}

// Discard closes the connection at the end of a test. It ignores the error:
// by then the server may have closed the connection, which is often what the
// test checked.
func (c *Client) Discard() { _ = c.Close() }

// ClosedReason returns the reason of a *Closed error.
func ClosedReason(err error) (moor.Reason, bool) {
	if closed, ok := errors.AsType[*Closed](err); ok {
		return closed.Reason, true
	}
	return 0, false
}
