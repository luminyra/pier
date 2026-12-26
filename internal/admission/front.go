package admission

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"

	"github.com/luminyra/moor"
	"github.com/luminyra/seal/pass"
)

// Config configures a Front.
type Config struct {
	// TCP and WS are the addresses to listen on. An empty one is off.
	TCP, WS string
	// TLS serves both listeners with TLS. Nil serves plaintext.
	TLS *tls.Config
	// Limits bound the connections.
	Limits Limits
	// Proxies are the gateways in front of the WebSocket listener that say
	// in Identity-Client-Ip where a connection comes from.
	Proxies []netip.Prefix
	// AuthTimeout bounds the reading of a request, as it does moor's
	// handshake.
	AuthTimeout time.Duration
	// Refused is called for every refusal, for metrics.
	Refused func(Reason)
	Logger  *slog.Logger
	// Listen opens the listeners; nil listens on the network.
	Listen func(ctx context.Context, network, address string) (net.Listener, error)
}

// Front runs a moor.Server behind listeners of its own, which count its
// connections. It is an endpoint of srv in the server's place. The server's
// Auth has to be the one that [Front.Guard] returns.
type Front struct {
	*moor.Server
	cfg     Config
	limiter *limiter
	auth    moor.Authenticator // of Guard, which checks what a request carries
	http    *http.Server
	failed  chan error
	open    atomic.Int64 // connections of the WebSocket listener, of any kind
	hint    sync.Once

	tcpAddr, wsAddr net.Addr
}

const (
	// retryAfter is what a refused client is told to wait, in seconds.
	retryAfter = "5"
	// linger is how long a refused connection waits for the client to
	// close, so that it can read why.
	linger = time.Second
)

// New returns a Front of server, whose ListenTCP and ListenWS stay empty.
func New(server *moor.Server, cfg Config) *Front {
	f := &Front{Server: server, cfg: cfg, failed: make(chan error, 2)}
	if f.cfg.Logger == nil {
		f.cfg.Logger = slog.Default()
	}
	if f.cfg.Listen == nil {
		f.cfg.Listen = new(net.ListenConfig).Listen
	}
	if f.cfg.AuthTimeout <= 0 {
		f.cfg.AuthTimeout = 10 * time.Second
	}
	f.limiter = newLimiter(cfg.Limits, func(r Reason, since map[Reason]int) {
		if cfg.Refused != nil {
			cfg.Refused(r)
		}
		if len(since) == 0 {
			return
		}
		attrs := make([]slog.Attr, 0, len(since))
		for reason, n := range since {
			attrs = append(attrs, slog.Int(string(reason), n))
		}
		f.cfg.Logger.LogAttrs(context.Background(), slog.LevelWarn, "connections refused by connections.max_*; told once a minute", attrs...)
	})
	return f
}

// Admission returns the connections that hold a place.
func (f *Front) Admission() Stats { return f.limiter.stats() }

// TCPAddr returns the address of the TCP listener after Start, or nil.
func (f *Front) TCPAddr() net.Addr { return f.tcpAddr }

// WSAddr returns the address of the WebSocket listener after Start, or nil.
func (f *Front) WSAddr() net.Addr { return f.wsAddr }

// Start starts the server and opens the listeners.
func (f *Front) Start(ctx context.Context) error {
	listen := func(address string) (net.Listener, error) {
		if address == "" {
			return nil, nil
		}
		return f.cfg.Listen(ctx, "tcp", address)
	}
	tcp, err := listen(f.cfg.TCP)
	if err != nil {
		return err
	}
	web, err := listen(f.cfg.WS)
	if err == nil {
		err = f.Server.Start(ctx)
	}
	if err != nil {
		for _, ln := range []net.Listener{tcp, web} {
			if ln != nil {
				_ = ln.Close()
			}
		}
		return err
	}
	if tcp != nil {
		f.tcpAddr = tcp.Addr()
		go func() { f.fail(f.Serve(&tcpListener{Listener: tcp, f: f})) }()
	}
	if web != nil {
		f.wsAddr = web.Addr()
		f.http = &http.Server{
			Handler:           http.HandlerFunc(f.serveWS),
			ReadHeaderTimeout: f.cfg.AuthTimeout,
			ReadTimeout:       f.cfg.AuthTimeout,
			IdleTimeout:       2 * time.Minute,
			ErrorLog:          slog.NewLogLogger(f.cfg.Logger.Handler(), slog.LevelDebug),
			ConnContext: func(ctx context.Context, c net.Conn) context.Context {
				return context.WithValue(ctx, connKey{}, c)
			},
		}
		go func() {
			if err := f.http.Serve(&wsListener{Listener: web, f: f}); !errors.Is(err, http.ErrServerClosed) {
				f.fail(err)
			}
		}()
	}
	return nil
}

func (f *Front) fail(err error) {
	if err != nil {
		f.failed <- err
	}
}

// Wait blocks until the server stops, or a listener fails.
func (f *Front) Wait() error {
	stopped := make(chan error, 1)
	go func() { stopped <- f.Server.Wait() }()
	select {
	case err := <-stopped:
		return err
	case err := <-f.failed:
		return err
	}
}

// Shutdown stops accepting connections and drains the server.
func (f *Front) Shutdown(ctx context.Context) error {
	f.closeHTTP()
	return f.Server.Shutdown(ctx)
}

// Close closes every connection and listener at once.
func (f *Front) Close() error {
	f.closeHTTP()
	return f.Server.Close()
}

func (f *Front) closeHTTP() {
	if f.http != nil {
		_ = f.http.Close()
	}
}

// secure puts TLS on a connection. The handshake runs with the first read,
// under the deadline of that.
func (f *Front) secure(c net.Conn) net.Conn {
	if f.cfg.TLS == nil {
		return c
	}
	return tls.Server(c, f.cfg.TLS)
}

// conn is a client's connection, which gives its place back as it closes.
// Whoever serves it closes it, whatever went wrong, so nothing else has to
// remember the place.
type conn struct {
	net.Conn
	web    bool
	closed func() // may be nil

	once     sync.Once
	gone     atomic.Bool
	place    atomic.Pointer[place]
	refused  atomic.Bool
	upgraded atomic.Bool
	// who is what the request said, until moor asks for it.
	who atomic.Pointer[moor.Identity]
}

type connKey struct{}

// addr is the address of a connection, by which Guard finds it.
type addr struct {
	net.Addr
	c *conn
}

func (c *conn) RemoteAddr() net.Addr { return addr{c.Conn.RemoteAddr(), c} }

func (c *conn) Close() error {
	err := c.Conn.Close()
	c.once.Do(func() {
		c.gone.Store(true)
		if p := c.place.Load(); p != nil {
			p.leave()
		}
		if c.closed != nil {
			c.closed()
		}
	})
	return err
}

// hold keeps p until the connection closes, which it may have already.
func (c *conn) hold(p *place) {
	c.place.Store(p)
	if c.gone.Load() {
		p.leave()
	}
}

// Write fails once the connection was refused, so that moor's own refusal,
// which would tell the client not to come back, does not follow.
func (c *conn) Write(b []byte) (int, error) {
	if c.refused.Load() {
		return 0, net.ErrClosed
	}
	return c.Conn.Write(b)
}

// refuse tells a client that has not signed in why it is refused, in moor's
// Close frame and, over a WebSocket, the close code that moor gives it, and
// waits a moment for the client to close. moor closes the connection after.
func (c *conn) refuse(e *Error) {
	now := time.Now()
	_ = c.SetWriteDeadline(now.Add(linger))
	_, err := c.Conn.Write(c.goodbye(e))
	c.refused.Store(true)
	if err != nil {
		return
	}
	if half, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		_ = half.CloseWrite()
	}
	_ = c.SetReadDeadline(now.Add(linger))
	_, _ = io.Copy(io.Discard, io.LimitReader(c.Conn, 64<<10))
}

// goodbye is the Close frame that tells e.
func (c *conn) goodbye(e *Error) []byte {
	text := e.Reason.text()
	b := moor.AppendFrame(nil, moor.CloseFrame(moor.ReasonOverloaded, text))
	if c.web {
		// The texts are short, so that one byte tells each length.
		code := binary.BigEndian.AppendUint16(nil, 4000+uint16(moor.ReasonOverloaded))
		b = append([]byte{0x82, byte(len(b))}, b...)   //nolint:gosec // see above
		b = append(b, 0x88, byte(len(code)+len(text))) //nolint:gosec // see above
		b = append(append(b, code...), text...)
	}
	return b
}

// end closes a connection that lost its place to another while it signed in.
func (c *conn) end(e *Error) {
	if !c.web || c.upgraded.Load() {
		_ = c.SetWriteDeadline(time.Now().Add(linger))
		_, _ = c.Conn.Write(c.goodbye(e))
		c.refused.Store(true)
	}
	_ = c.Close()
}

// tcpListener counts connections as it accepts them. A refused one is told
// so, but for TLS, whose handshake it would have to wait for.
type tcpListener struct {
	net.Listener
	f *Front
}

func (l *tcpListener) Accept() (net.Conn, error) {
	for {
		raw, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		peer, err := netip.ParseAddrPort(raw.RemoteAddr().String())
		if err != nil {
			_ = l.f.limiter.refuse(UnknownSource)
			_ = raw.Close()
			continue
		}
		c := &conn{Conn: l.f.secure(raw)}
		p, refusal := l.f.limiter.enter(sourceOf(peer.Addr()), c.end)
		if refusal != nil {
			if l.f.cfg.TLS == nil {
				_ = raw.SetWriteDeadline(time.Now().Add(linger))
				_, _ = raw.Write(moor.AppendFrame(nil, moor.CloseFrame(moor.ReasonOverloaded, refusal.Reason.text())))
			}
			_ = raw.Close()
			continue
		}
		c.hold(p)
		return c, nil
	}
}

// wsListener wraps connections, whose source only the request tells. Beyond
// what the total limit and the idle connections of a gateway explain, it
// closes them at once.
type wsListener struct {
	net.Listener
	f *Front
}

func (l *wsListener) Accept() (net.Conn, error) {
	for {
		raw, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		if most := l.f.cfg.Limits.Total; most > 0 && l.f.open.Load() >= int64(most+most/4+64) {
			_ = l.f.limiter.refuse(Total)
			_ = raw.Close()
			continue
		}
		l.f.open.Add(1)
		return &conn{Conn: l.f.secure(raw), web: true, closed: func() { l.f.open.Add(-1) }}, nil
	}
}

// writer notes whether the connection was taken over by the upgrade.
type writer struct {
	http.ResponseWriter
	hijacked bool
}

func (w *writer) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *writer) WriteHeader(status int) {
	if status == http.StatusTooManyRequests || status == http.StatusServiceUnavailable {
		w.Header().Set("Retry-After", retryAfter)
	}
	w.ResponseWriter.WriteHeader(status)
}

type problem struct {
	Type   string `json:"type"`
	Title  string `json:"title"`
	Status int    `json:"status"`
	Detail string `json:"detail"`
}

// serveWS gives the request a place, which the connection keeps when it
// becomes a WebSocket, and which is given back at once when it does not.
func (f *Front) serveWS(rw http.ResponseWriter, r *http.Request) {
	w := &writer{ResponseWriter: rw}
	c, ok := r.Context().Value(connKey{}).(*conn)
	if !ok {
		http.Error(w, "no connection", http.StatusInternalServerError)
		return
	}
	from, known := sourceIn(r, f.cfg.Proxies)
	if len(f.cfg.Proxies) == 0 && r.Header.Get(pass.HeaderClientIP) != "" {
		f.hint.Do(func() {
			f.cfg.Logger.Warn("a request says where it comes from, as those of a gateway do, but listen.trusted_proxies is empty: every client of a gateway counts as one source")
		})
	}
	var p *place
	var refusal *Error
	if !known {
		refusal = f.limiter.refuse(UnknownSource)
	} else if id, err := f.carried(r); err == nil {
		// It does not wait: those that do cannot keep it out.
		if p, refusal = f.limiter.signedIn(from, id.User, id.Device); refusal == nil {
			c.who.Store(&id)
		}
	} else if errors.Is(err, moor.ErrNoCredentials) {
		p, refusal = f.limiter.enter(from, c.end)
	} else {
		// moor refuses it, and reports it, without a place.
		f.ServeHTTP(w, r)
		return
	}
	if refusal != nil {
		status := refusal.HTTPStatus()
		w.Header().Set("Content-Type", "application/problem+json")
		w.WriteHeader(status)
		if body, err := json.Marshal(problem{"about:blank", http.StatusText(status), status, refusal.Reason.text()}); err == nil {
			_, _ = w.Write(body)
		}
		return
	}
	c.hold(p)
	defer func() {
		c.who.Store(nil)
		if !w.hijacked {
			c.place.Store(nil)
			p.leave()
		}
	}()
	f.ServeHTTP(w, r)
}

func (w *writer) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	c, rw, err := http.NewResponseController(w.ResponseWriter).Hijack()
	if w.hijacked = err == nil; w.hijacked {
		if own, ok := c.(*conn); ok {
			own.upgraded.Store(true)
		}
	}
	return c, rw, err
}

// Guard returns an Authenticator that also applies the limits of those who
// have signed in.
func (f *Front) Guard(next moor.Authenticator) moor.Authenticator {
	f.auth = next
	return &guard{next, f}
}

// carried returns who the credentials of a request are of. It fails with
// moor.ErrNoCredentials for one that carries none.
func (f *Front) carried(r *http.Request) (moor.Identity, error) {
	ctx, cancel := context.WithTimeout(r.Context(), f.cfg.AuthTimeout)
	defer cancel()
	id, err := f.auth.Authenticate(ctx, moor.Handshake{Transport: "ws", Request: r, TLS: r.TLS})
	if err == nil && (id.User == "" || id.Device == "") {
		err = errors.New("pier: an identity without a user or a device")
	}
	return id, err
}

type guard struct {
	next moor.Authenticator
	f    *Front
}

func (g *guard) Authenticate(ctx context.Context, h moor.Handshake) (moor.Identity, error) {
	if h.Request != nil && h.Credentials == nil {
		if c, ok := h.Request.Context().Value(connKey{}).(*conn); ok {
			if who := c.who.Load(); who != nil {
				return *who, nil // checked, and counted, a moment ago
			}
		}
	}
	id, err := g.next.Authenticate(ctx, h)
	if err != nil || h.Current != nil {
		return id, err
	}
	// Before the upgrade the request has the connection, after it the address.
	var c *conn
	upgraded := true
	if a, ok := h.RemoteAddr.(addr); ok {
		c = a.c
	} else if h.Request != nil {
		c, _ = h.Request.Context().Value(connKey{}).(*conn)
		upgraded = false
	}
	if c == nil {
		return moor.Identity{}, errors.New("pier: a connection of no listener")
	}
	err = &Error{Reason: WaitedLongest}
	if p := c.place.Load(); p != nil {
		err = p.admit(id.User, id.Device)
	}
	if refusal, ok := errors.AsType[*Error](err); ok && upgraded {
		c.refuse(refusal)
	}
	if err != nil {
		return moor.Identity{}, err
	}
	return id, nil
}
