// Command backend is a tiny chat service behind pier, for trying pier out. It
// answers service 1, method 1 (Send) over NATS, pushes the text to every
// device of the sender through a moor.Router, and stands in for ward: it
// serves a JWKS and hands out development tokens.
//
//	go run ./examples/backend
//	curl 'http://127.0.0.1:9000/token?user=ada&device=laptop&platform=macos'
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/luminyra/dove"
	dovenats "github.com/luminyra/dove/nats"
	"github.com/luminyra/errs"
	"github.com/luminyra/moor"
	moornats "github.com/luminyra/moor/nats"
	pier "github.com/luminyra/pier/api"
	"github.com/luminyra/seal"
	"github.com/luminyra/seal/pass"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

var (
	commandSend    = pier.Command(1, 1)      // service 1, method 1: the client sends text
	commandMessage = pier.Command(1, 0x8001) // pushed to the sender's devices
)

func main() {
	natsURL := flag.String("nats", "nats://127.0.0.1:4222", "NATS server")
	listen := flag.String("listen", ":9000", "address of the JWKS and the token endpoint")
	issuer := flag.String("issuer", "https://ward.example", "iss of the tokens, pier's auth.issuer")
	app := flag.String("app", "demo", "aud of the tokens, in pier's auth.apps")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	err := run(ctx, *natsURL, *listen, *issuer, *app)
	stop()
	if err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, natsURL, listen, issuer, app string) error {
	key, err := seal.GenerateKey("EdDSA")
	if err != nil {
		return err
	}
	ring, err := seal.NewKeyRing(key)
	if err != nil {
		return err
	}
	signer, err := seal.NewSigner(seal.SignerConfig{Issuer: issuer, Keys: ring, Type: "at+jwt", TTL: time.Hour})
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	mux.Handle("GET /.well-known/jwks.json", ring.Handler(time.Minute))
	mux.HandleFunc("GET /token", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		user, device := q.Get("user"), q.Get("device")
		if user == "" || device == "" {
			http.Error(w, "user and device are required", http.StatusBadRequest)
			return
		}
		token, err := signer.Sign(r.Context(), seal.Token{Subject: user, Audience: []string{app}, Extra: map[string]any{
			"sid": "s-" + user + "-" + device, "device_id": device, "platform": q.Get("platform"),
		}})
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if _, err := fmt.Fprintln(w, token); err != nil {
			log.Printf("token: %v", err)
		}
	})
	server := &http.Server{Addr: listen, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() { log.Print(server.ListenAndServe()) }()
	defer func() {
		if err := server.Close(); err != nil {
			log.Printf("close: %v", err)
		}
	}()

	conn, err := natsgo.Connect(natsURL, natsgo.MaxReconnects(-1))
	if err != nil {
		return err
	}
	defer conn.Close()
	js, err := jetstream.New(conn)
	if err != nil {
		return err
	}
	// The same bucket and push prefix as pier's routes.bucket and
	// nats.push_prefix.
	locator, err := moornats.NewLocator(ctx, moornats.Config{JetStream: js, Bucket: pier.DefaultRoutesBucket})
	if err != nil {
		return err
	}
	direct, err := dovenats.NewDirect(dovenats.DirectConfig{Conn: conn, Prefix: pier.DefaultPushPrefix})
	if err != nil {
		return err
	}
	router := &moor.Router{Locator: locator, Publisher: direct}

	exchange, err := dovenats.NewExchange(dovenats.ExchangeConfig{Conn: conn, Prefix: pier.DefaultRPCPrefix})
	if err != nil {
		return err
	}
	calls, err := exchange.Answer("chat", "chat") // a queue group shares requests between replicas
	if err != nil {
		return err
	}
	responder := dove.NewResponder(calls, func(ctx context.Context, req dove.Message) (dove.Message, error) {
		// pier forwards the caller in Identity-* headers. This example's pier
		// signs nothing; a deployment gives pier auth.identity.secret and
		// reads them with ward's SDK, verifier.ReadIdentity.
		who, err := pass.Read(pass.MapCarrier(req.Headers))
		if err != nil || who.Subject == "" {
			return dove.Message{}, errs.New("no caller", errs.Code.Attr("UNAUTHENTICATED"))
		}
		if r, err := pier.ReadRequest(req.Headers); err != nil || r.Command != commandSend {
			return dove.Message{}, errs.New("unknown command", errs.Code.Attr("UNIMPLEMENTED"))
		}
		if len(req.Payload) == 0 {
			return dove.Message{}, errs.New("empty message", errs.Code.Attr("INVALID_ARGUMENT"), errs.Public.Attr("Write something first."))
		}
		frame := moor.Frame{Kind: moor.KindPush, Command: commandMessage, Payload: fmt.Appendf(nil, "%s: %s", who.Subject, req.Payload)}
		// pier keys connections by app and user, "<app>:<user>".
		if err := router.Deliver(ctx, frame, moor.Target{User: pier.UserKey(who.App, who.Subject)}); err != nil {
			log.Printf("push: %v", err)
		}
		return dove.Message{Payload: []byte("sent")}, nil
	}, dove.ResponderConfig{Concurrency: 16})
	if err := responder.Start(ctx); err != nil {
		return err
	}
	log.Printf("chat backend on NATS %s; tokens at http://%s/token?user=ada&device=laptop", natsURL, listen)
	<-ctx.Done()
	shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	return responder.Shutdown(shutdown)
}
