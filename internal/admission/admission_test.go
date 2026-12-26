package admission

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/luminyra/moor"
	"github.com/luminyra/trans/ws"
)

// auth signs in with "user/device" as the token; "panic" and "bad" fail.
type auth struct{}

func (auth) Authenticate(_ context.Context, h moor.Handshake) (moor.Identity, error) {
	token := string(h.Credentials)
	if h.Credentials == nil && h.Request != nil {
		if token = h.Request.Header.Get("Authorization"); token == "" {
			return moor.Identity{}, moor.ErrNoCredentials
		}
	}
	if token == "panic" {
		panic("in the authenticator")
	}
	user, device, ok := strings.Cut(token, "/")
	if !ok {
		return moor.Identity{}, errors.New("bad token")
	}
	return moor.Identity{User: user, Device: device}, nil
}

type counts struct {
	mu sync.Mutex
	n  map[Reason]int
}

func (c *counts) add(r Reason) { c.mu.Lock(); c.n[r]++; c.mu.Unlock() }
func (c *counts) of(r Reason) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n[r]
}

func start(t *testing.T, l Limits, proxies ...string) (*Front, *counts) {
	t.Helper()
	c := &counts{n: map[Reason]int{}}
	p, bad := ParseProxies(proxies)
	if bad >= 0 {
		t.Fatal("proxies")
	}
	quiet := slog.New(slog.DiscardHandler)
	server := &moor.Server{AuthTimeout: 300 * time.Millisecond, Logger: quiet,
		CheckOrigin: func(r *http.Request) bool { return r.Header.Get("Origin") == "" }}
	f := New(server, Config{TCP: "127.0.0.1:0", WS: "127.0.0.1:0", Limits: l, Proxies: p, AuthTimeout: 300 * time.Millisecond, Refused: c.add, Logger: quiet})
	server.Auth = f.Guard(auth{})
	if err := f.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	return f, c
}

func (f *Front) dial(t *testing.T, header ...string) (*ws.Conn, int) {
	t.Helper()
	h := http.Header{}
	for i := 0; i < len(header); i += 2 {
		h.Add(header[i], header[i+1])
	}
	c, resp, err := (&ws.Dialer{Header: h}).Dial(t.Context(), "ws://"+f.WSAddr().String()+"/")
	status := 0
	if resp != nil {
		status = resp.StatusCode
		_ = resp.Body.Close()
	}
	if err != nil {
		return nil, status
	}
	t.Cleanup(func() { _ = c.Close() })
	return c, status
}

func next(t *testing.T, c *ws.Conn) moor.Frame {
	t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, b, err := c.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}
	f, err := moor.ParseFrame(b)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func signIn(t *testing.T, c *ws.Conn, token string) moor.Frame {
	t.Helper()
	if err := c.WriteMessage(ws.Binary, moor.AppendFrame(nil, moor.Frame{Kind: moor.KindAuth, ID: 1, Payload: []byte(token)})); err != nil {
		t.Fatal(err)
	}
	return next(t, c)
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("timed out: " + what)
		}
	}
}

func empty(t *testing.T, f *Front) {
	t.Helper()
	eventually(t, "every place back", func() bool { return f.Admission() == Stats{} && f.open.Load() == 0 })
}

func TestWaitingPerSource(t *testing.T) {
	f, c := start(t, Limits{WaitingPerSource: 2}, "127.0.0.1")
	a, _ := f.dial(t, "Identity-Client-Ip", "192.0.2.1")
	other, status := f.dial(t, "Identity-Client-Ip", "192.0.2.2")
	if status != 101 {
		t.Fatalf("another source: %d", status)
	}
	f.dial(t, "Identity-Client-Ip", "192.0.2.1")
	// A third takes the place of the first behind the address, which is told
	// to come back later, and signs in: those that say nothing do not keep it
	// out. The other source is left alone.
	third, status := f.dial(t, "Identity-Client-Ip", "192.0.2.1")
	if status != 101 {
		t.Fatalf("third: %d", status)
	}
	if fr := signIn(t, third, "ada/1"); fr.Kind != moor.KindAuthOK {
		t.Fatal(fr.Kind)
	}
	if r, _ := moor.ParseClose(next(t, a).Payload); r != moor.ReasonOverloaded || c.of(WaitedLongest) != 1 {
		t.Fatal(r, c.n)
	}
	if fr := signIn(t, other, "bob/1"); fr.Kind != moor.KindAuthOK {
		t.Fatalf("another source: %s", fr.Kind)
	}
	// Those that never sign in are closed, and give their places back.
	eventually(t, "the silent ones closed", func() bool { return f.Admission().Waiting == 0 })
	_ = third.Close()
	_ = other.Close()
	empty(t, f)
}

func TestSignedIn(t *testing.T) {
	f, c := start(t, Limits{PerSource: 3, PerUser: 2, WaitingPerSource: 20})
	var open []*ws.Conn
	for _, token := range []string{"ada/1", "ada/2"} {
		w, _ := f.dial(t)
		if fr := signIn(t, w, token); fr.Kind != moor.KindAuthOK {
			t.Fatal(token, fr.Kind)
		}
		open = append(open, w)
	}
	// Over the user's limit, told in a frame that has the client back off,
	// and by the close code.
	w, _ := f.dial(t)
	fr := signIn(t, w, "ada/3")
	if r, text := moor.ParseClose(fr.Payload); fr.Kind != moor.KindClose || r != moor.ReasonOverloaded || !r.Reconnect() || !strings.Contains(text, "account") {
		t.Fatalf("%s %s %q", fr.Kind, r, text)
	}
	_, _, err := w.ReadMessage()
	if ce, ok := errors.AsType[*ws.CloseError](err); !ok || ce.Code != 4007 {
		t.Fatalf("close code: %v", err)
	}
	// The same, with the token in the request.
	if _, status := f.dial(t, "Authorization", "ada/3"); status != http.StatusTooManyRequests {
		t.Fatal(status)
	}
	// A device that is back replaces its connection of before.
	w, _ = f.dial(t)
	if fr := signIn(t, w, "ada/1"); fr.Kind != moor.KindAuthOK {
		t.Fatalf("a device that is back: %s", fr.Kind)
	}
	if r, _ := moor.ParseClose(next(t, open[0]).Payload); r != moor.ReasonReplaced {
		t.Fatal(r)
	}
	_ = open[0].Close()
	eventually(t, "the replaced one gone", func() bool { return f.Admission().Total == 2 })
	if _, status := f.dial(t, "Authorization", "bob/1"); status != 101 {
		t.Fatal(status)
	}
	if _, status := f.dial(t, "Authorization", "eve/1"); status != http.StatusTooManyRequests {
		t.Fatalf("over the source's limit: %d", status)
	}
	if c.of(User) != 2 || c.of(Source) != 1 {
		t.Fatalf("counted %v", c.n)
	}
	_ = f.Close()
	empty(t, f)
}

func TestTotal(t *testing.T) {
	f, c := start(t, Limits{Total: 2})
	f.dial(t, "Authorization", "ada/1")
	f.dial(t, "Authorization", "bob/1")
	resp, err := http.Get("http://" + f.WSAddr().String()) //nolint:noctx // a test
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") == "" {
		t.Fatalf("%d %v", resp.StatusCode, resp.Header)
	}
	raw, err := net.Dial("tcp", f.TCPAddr().String()) //nolint:noctx // a test
	if err != nil {
		t.Fatal(err)
	}
	fr, err := moor.ReadFrame(bufio.NewReader(raw), 1024)
	if r, _ := moor.ParseClose(fr.Payload); err != nil || r != moor.ReasonOverloaded {
		t.Fatalf("over TCP: %v %v", r, err)
	}
	_ = raw.Close()
	if c.of(Total) != 2 {
		t.Fatal(c.n)
	}
}

// Connections that send no request cannot pile up either.
func TestSilentPeers(t *testing.T) {
	f, c := start(t, Limits{Total: 1})
	for range 1 + 64 + 3 {
		raw, err := net.Dial("tcp", f.WSAddr().String()) //nolint:noctx // a test
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = raw.Close() })
	}
	eventually(t, "three closed at once", func() bool { return c.of(Total) == 3 })
	empty(t, f)
}

func TestSource(t *testing.T) {
	proxies, _ := ParseProxies([]string{"127.0.0.1", "10.0.0.0/8", "::1"})
	for name, tc := range map[string]struct {
		peer    string
		headers []string
		want    string
	}{
		"by the gateway":            {"127.0.0.1:1", []string{"Identity-Client-Ip", "203.0.113.9"}, "203.0.113.9"},
		"IPv6 by its /64":           {"[::1]:1", []string{"Identity-Client-Ip", "2001:db8:1:2:3:4:5:6"}, "2001:db8:1:2::/64"},
		"IPv4 in IPv6":              {"10.1.1.1:1", []string{"Identity-Client-Ip", "::ffff:203.0.113.9"}, "203.0.113.9"},
		"nothing said":              {"127.0.0.1:1", nil, ""},
		"other headers do not help": {"127.0.0.1:1", []string{"X-Forwarded-For", "203.0.113.9", "Cf-Connecting-Ip", "203.0.113.9"}, ""},
		"other headers do not harm": {"127.0.0.1:1", []string{"Identity-Client-Ip", "203.0.113.9", "X-Forwarded-For", "198.51.100.1", "Cf-Connecting-Ip", "198.51.100.1"}, "203.0.113.9"},
		"said twice":                {"127.0.0.1:1", []string{"Identity-Client-Ip", "203.0.113.9", "Identity-Client-Ip", "203.0.113.8"}, ""},
		"a list":                    {"127.0.0.1:1", []string{"Identity-Client-Ip", "203.0.113.9, 203.0.113.8"}, ""},
		"no address":                {"127.0.0.1:1", []string{"Identity-Client-Ip", "unknown"}, ""},
		"unspecified":               {"127.0.0.1:1", []string{"Identity-Client-Ip", "0.0.0.0"}, ""},
		"unspecified in IPv6":       {"127.0.0.1:1", []string{"Identity-Client-Ip", "::ffff:0.0.0.0"}, ""},
		"forged by a client":        {"198.51.100.7:1", []string{"Identity-Client-Ip", "203.0.113.9", "X-Forwarded-For", "203.0.113.9"}, "198.51.100.7"},
		"no peer":                   {"pipe", []string{"Identity-Client-Ip", "203.0.113.9"}, ""},
	} {
		r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
		r.RemoteAddr = tc.peer
		for i := 0; i < len(tc.headers); i += 2 {
			r.Header.Add(tc.headers[i], tc.headers[i+1])
		}
		if got, ok := sourceIn(r, proxies); got.address != tc.want || ok != (tc.want != "") {
			t.Errorf("%s: %q %v, want %q", name, got.address, ok, tc.want)
		}
	}
	if _, bad := ParseProxies([]string{"10.0.0.0/8", "quay"}); bad != 1 {
		t.Error("a name is no proxy")
	}
}

func TestUnknownSource(t *testing.T) {
	f, c := start(t, Limits{}, "127.0.0.0/8")
	if _, status := f.dial(t, "Authorization", "ada/1"); status != http.StatusForbidden || c.of(UnknownSource) != 1 {
		t.Fatalf("%d %v", status, c.n)
	}
	// IPv6 addresses of one /64 are one source.
	f, _ = start(t, Limits{WaitingPerSource: 1}, "127.0.0.1")
	first, _ := f.dial(t, "Identity-Client-Ip", "2001:db8::1")
	f.dial(t, "Identity-Client-Ip", "2001:db8:0:1::1")
	if n := f.Admission().Waiting; n != 2 {
		t.Fatalf("another /64: %d wait", n)
	}
	f.dial(t, "Identity-Client-Ip", "2001:db8::2")
	if r, _ := moor.ParseClose(next(t, first).Payload); r != moor.ReasonOverloaded || f.Admission().Waiting != 2 {
		t.Fatalf("the same /64: %v, %d wait", r, f.Admission().Waiting)
	}
}

func TestToldOnceAMinute(t *testing.T) {
	var told []map[Reason]int
	n := 0
	l := newLimiter(Limits{WaitingPerSource: 1}, func(_ Reason, since map[Reason]int) {
		if n++; len(since) > 0 {
			told = append(told, since)
		}
	})
	now := time.Unix(1e9, 0)
	l.now = func() time.Time { return now }
	for range 101 {
		if _, err := l.enter(source{address: "a"}, nil); err != nil {
			t.Fatal(err)
		}
	}
	now = now.Add(time.Minute)
	_, _ = l.enter(source{address: "a"}, nil)
	if n != 101 || len(told) != 2 || told[0][WaitedLongest] != 1 || told[1][WaitedLongest] != 100 {
		t.Fatalf("%d counted, told %v", n, told)
	}
}

func TestPlace(t *testing.T) {
	l := newLimiter(Limits{PerUser: 1}, nil)
	in := func(user, device string) (*place, error) {
		p, _ := l.enter(source{address: "a", network: "n"}, nil)
		return p, p.admit(user, device)
	}
	first, err := in("ada", "1")
	if err != nil || first.admit("ada", "1") != nil {
		t.Fatal(err)
	}
	// The same device again, but not without end.
	second, err := in("ada", "1")
	if err != nil {
		t.Fatal(err)
	}
	third, err := in("ada", "1")
	if err == nil {
		t.Fatal("a device may fill the node")
	}
	for _, p := range []*place{first, second, third, first} {
		p.leave()
	}
	if l.stats() != (Stats{}) || len(l.waiting)+len(l.sources)+len(l.users) != 0 {
		t.Fatalf("%+v", l)
	}
	// Not an error of the credentials, after which a client signs out.
	if e, ok := errors.AsType[*Error](first.admit("ada", "1")); !ok || e.Reason != WaitedLongest {
		t.Fatal(e)
	}
}

func TestListenFails(t *testing.T) {
	taken, err := net.Listen("tcp", "127.0.0.1:0") //nolint:noctx // a test
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = taken.Close() }()
	server := &moor.Server{Auth: auth{}}
	if err := New(server, Config{TCP: "127.0.0.1:0", WS: taken.Addr().String()}).Start(t.Context()); err == nil {
		t.Fatal("started on a taken port")
	}
	if err := New(server, Config{TCP: taken.Addr().String()}).Start(t.Context()); err == nil {
		t.Fatal("started on a taken port")
	}
}

// TestChurn ends connections in every way at once, and expects every place
// back. Its connections stay few: ports of this machine are limited.
func TestChurn(t *testing.T) {
	f, _ := start(t, Limits{Total: 12, Waiting: 5, WaitingPerSource: 4, WaitingPerNetwork: 6, PerSource: 8, PerNetwork: 9, PerUser: 3}, "127.0.0.1")
	var wg sync.WaitGroup
	for worker := range 12 {
		wg.Go(func() {
			r := rand.New(rand.NewPCG(uint64(worker), 1))
			for range 25 {
				from := []string{"192.0.2.1", "192.0.2.2", "2001:db8::1", "2001:db8:0:1::1", "nonsense"}[r.IntN(5)]
				token := string("abc"[r.IntN(3)]) + "/" + string("1234"[r.IntN(4)])
				frame := func(k moor.Kind, p string) []byte {
					return moor.AppendFrame(nil, moor.Frame{Kind: k, ID: 1, Payload: []byte(p)})
				}
				how := r.IntN(9)
				if how == 0 { // cut off in the middle of the request, or of a frame
					network := []string{f.TCPAddr().String(), f.WSAddr().String()}[r.IntN(2)]
					if c, err := net.Dial("tcp", network); err == nil { //nolint:noctx // a test
						_, _ = c.Write([]byte("GET / HT"))
						_ = c.Close()
					}
					continue
				}
				h := http.Header{"Identity-Client-Ip": {from}}
				switch how {
				case 1:
					h.Set("Origin", "https://evil.example") // the upgrade fails
				case 2:
					h.Set("Authorization", "bad")
				case 3:
					h.Set("Authorization", "panic")
				case 4:
					h.Set("Authorization", token)
				}
				c, resp, err := (&ws.Dialer{Header: h}).Dial(context.Background(), "ws://"+f.WSAddr().String()+"/")
				if resp != nil {
					_ = resp.Body.Close()
				}
				if err != nil {
					continue
				}
				switch how {
				case 5:
					_ = c.WriteMessage(ws.Binary, frame(moor.KindAuth, "panic"))
				case 6:
					_ = c.WriteMessage(ws.Text, []byte("no frame"))
				case 7: // says nothing, until its time is up
				default:
					_ = c.WriteMessage(ws.Binary, frame(moor.KindAuth, token))
				}
				_ = c.SetReadDeadline(time.Now().Add(time.Duration(r.IntN(500)) * time.Millisecond))
				_, _, _ = c.ReadMessage()
				_ = c.Close()
			}
		})
	}
	wg.Wait()
	empty(t, f)
	if n := len(f.limiter.waiting) + len(f.limiter.sources) + len(f.limiter.users); n != 0 {
		t.Fatalf("%d entries left", n)
	}
}

func TestRefuseToldToTLSClientsToo(t *testing.T) {
	a, b := net.Pipe()
	c := &conn{Conn: a, web: true}
	done := make(chan []byte, 1)
	go func() { x, _ := io.ReadAll(io.LimitReader(b, 200)); done <- x }()
	c.refuse(&Error{User})
	_ = c.Close()
	if x := <-done; !bytes.Contains(x, []byte("account")) {
		t.Fatalf("%q", x)
	}
	if _, err := c.Write([]byte("more")); !errors.Is(err, net.ErrClosed) {
		t.Fatal(err)
	}
}

// Those who wait without signing in cannot keep out those who sign in: not
// one who brings a token, and not one who sends it after the upgrade.
func TestWaitingKeepsNobodyOut(t *testing.T) {
	f, c := start(t, Limits{Total: 6, Waiting: 4, WaitingPerSource: 2}, "127.0.0.1")
	var crowd []*ws.Conn
	wait := func(from string) {
		t.Helper()
		w, status := f.dial(t, "Identity-Client-Ip", from)
		if w == nil {
			t.Fatalf("one that waits: %d", status)
		}
		crowd = append(crowd, w)
	}
	for _, from := range []string{"192.0.2.1", "192.0.2.1", "192.0.2.2", "192.0.2.2"} {
		wait(from)
	}
	// A fifth takes the place of the first, which is told to come back later.
	late, _ := f.dial(t, "Identity-Client-Ip", "192.0.2.3")
	if fr := signIn(t, late, "ada/1"); fr.Kind != moor.KindAuthOK {
		t.Fatalf("a client that signs in after the upgrade: %s", fr.Kind)
	}
	if r, _ := moor.ParseClose(next(t, crowd[0]).Payload); r != moor.ReasonOverloaded || !r.Reconnect() {
		t.Fatal(r)
	}
	if c.of(WaitedLongest) != 1 {
		t.Fatal(c.n)
	}
	// The places left, and then those of who waits, go to whoever has a token.
	wait("192.0.2.4")
	for i, token := range []string{"bob/1", "cid/1", "dan/1", "eve/1", "fay/1"} {
		if _, status := f.dial(t, "Identity-Client-Ip", "192.0.2.9", "Authorization", token); status != 101 {
			t.Fatalf("signed in %d: %d, %+v", i, status, f.Admission())
		}
	}
	if s := f.Admission(); s.Total != 6 || s.Waiting != 0 {
		t.Fatalf("%+v", s)
	}
	// Now the node is full of those who have signed in.
	for _, header := range [][]string{{"Authorization", "gus/1"}, nil} {
		if _, status := f.dial(t, append(header, "Identity-Client-Ip", "192.0.2.10")...); status != http.StatusServiceUnavailable {
			t.Fatalf("a full node: %d", status)
		}
	}
	_ = f.Close()
	empty(t, f)
}

// Who brings a token does not count as one that waits, and one that is
// refused holds nothing.
func TestTokenInRequest(t *testing.T) {
	f, c := start(t, Limits{WaitingPerSource: 1, PerSource: 2})
	f.dial(t)
	for _, token := range []string{"ada/1", "bob/1"} {
		if _, status := f.dial(t, "Authorization", token); status != 101 {
			t.Fatalf("%s: %d", token, status)
		}
	}
	if _, status := f.dial(t, "Authorization", "bad"); status != http.StatusUnauthorized {
		t.Fatal(status)
	}
	if s := f.Admission(); s.Total != 3 || s.Waiting != 1 || c.of(WaitedLongest) != 0 {
		t.Fatalf("%+v %v", s, c.n)
	}
}

// The /64s of one /56 together are limited too.
func TestNetwork(t *testing.T) {
	f, c := start(t, Limits{WaitingPerSource: 2, WaitingPerNetwork: 3, PerSource: 2, PerNetwork: 3}, "127.0.0.1")
	one := func(i int) string { return "2001:db8:0:" + string("0123456789"[i]) + "::1" }
	for _, header := range [][]string{nil, {"Authorization"}} {
		for i := range 4 {
			h := []string{"Identity-Client-Ip", one(i)}
			if header != nil {
				h = append(h, header[0], string("abcd"[i])+"/1")
			}
			want := 101
			if i == 3 && header != nil {
				want = http.StatusTooManyRequests
			}
			if _, status := f.dial(t, h...); status != want {
				t.Fatalf("%v, /64 %d: %d, want %d", header, i, status, want)
			}
		}
	}
	if c.of(WaitedLongest) != 1 || c.of(Source) != 1 {
		t.Fatal(c.n)
	}
	if _, status := f.dial(t, "Identity-Client-Ip", "2001:db8:0:100::1"); status != 101 {
		t.Fatalf("another /56: %d", status)
	}
}
