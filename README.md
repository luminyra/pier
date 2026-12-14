<img align="right" src="https://images.luminyra.dev/luminyra/github/pier/logo-v4.webp" alt="A red mooring bollard wrapped in rope." width="96" height="96">

# pier

pier is the long-connection gateway of an instant messaging platform. Android, iOS, macOS, Windows and web clients stay connected to a pier node for hours; pier checks who they are, keeps the connection alive, hands each request to the backend service that owns it over NATS, and lets any backend push frames to any device. It never looks inside a request or a push, so backends change their messages without redeploying pier.

- **Thin by design.** The high 16 bits of a command name a service, configured in one YAML file; pier forwards the payload untouched to `<rpc_prefix>.<subject>` with NATS request and reply, and returns the answer. Frames of one connection are forwarded one at a time, so a user's messages reach the backend in the order they were sent.
- **ward's tokens.** Connections authenticate with [ward](https://github.com/luminyra/ward) access tokens, checked against its JWKS, and refresh them in band. ward's webhooks close the connections of ended sessions and of deleted or disabled users at once.
- **Push from anywhere.** A backend delivers to a user's devices with a `moor.Router` on the same NATS cluster, whichever node holds them, and sees which devices are online and which apps are in the background.
- **Apps kept apart.** Connections are keyed by app and user, so apps that share ward's pool of users never reach, replace or close each other's connections.
- **Two transports, one frame format.** Raw TCP for native apps, WebSocket for browsers, optionally behind TLS, built on [moor](https://github.com/luminyra/moor).
- **Operable.** Rate limits per session, graceful drain that moves clients to other nodes at a bounded rate, Prometheus metrics, traces, structured logs, and hot reload of services and limits.

<p align="center"><img src="https://images.luminyra.dev/luminyra/github/pier/cover-v4.webp" alt="A mooring line stays looped around a red bollard as the water moves." width="640"></p>

## Contents

- [Status](#status) · [Quick start](#quick-start) · [Commands](#commands) · [Configuration](#configuration)
- [Client protocol](#client-protocol) · [Backend guide](#backend-guide) · [Operating](#operating) · [Development](#development)

## Status

First release, not yet tagged. The configuration and the error codes may still change before 1.0; the frame format is moor's version 1, which is stable.

```sh
go install github.com/luminyra/pier/cmd/pier@latest
```

## Quick start

<p align="center"><a href="https://images.luminyra.dev/luminyra/github/pier/demo-v4.webp"><img src="https://images.luminyra.dev/luminyra/github/pier/demo-v4.webp" alt="After authentication pier forwards a command over NATS. The reply and a separate device push can arrive in either order." width="760"></a></p>

NATS and pier run in Docker; an example chat backend, which also stands in for ward, and an example client run on the host. From the `pier` directory:

```sh
make image                                   # builds pier:dev from the workspace
docker compose -f examples/compose.yaml up   # nats:2.12 with JetStream, and pier
go run ./examples/backend                    # answers service 1 over NATS, serves a JWKS and dev tokens on :9000
go run ./examples/client -text hello         # signs in over TCP, sends one message
```

The client prints:

```text
connected, session s-ada-cli, ping every 30s
push 0x18001: ada: hello
response: sent
```

The backend answered the request (command `0x00010001`, service 1, method 1) with `sent` and pushed `ada: hello` to every device of `ada` in the app `demo`, the target `demo:ada`, through a `moor.Router`; the push may arrive before or after the response. Without Docker, run `nats-server -js` and `make run`, which uses [examples/pier.yaml](examples/pier.yaml), instead of the compose file. `curl localhost:9901/metrics` shows pier's metrics.

## Commands

| Command | Does |
| --- | --- |
| `pier -config pier.yaml` | serves |
| `pier check -config pier.yaml` | validates the configuration without serving or contacting anything; exit status 2 on error |
| `pier version` | prints the version |

## Configuration

Durations are written like `500ms`, `5s` or `2m`. Decoding is strict: an unknown key, or a key without a value, is an error, and every problem is reported at once with its field, such as `services[1].subject`.

`PIER_CONFIG` names the file when `-config` does not, and `${NAME}` in the file is replaced from the environment, which keeps secrets out of it. Most settings can be overridden by `PIER_` variables, such as `PIER_NATS_URL`, `PIER_NODE` or `PIER_WEBHOOK_SECRETS`; `pier -h` lists them. With `PIER_CONSUL_KEY` set, pier reads the YAML document from that Consul key first (`PIER_CONSUL_ADDR`, `PIER_CONSUL_TOKEN`), and the file and the environment override it.

pier reloads when the file or the Consul key changes, and on `SIGHUP`. `services`, `limits` and the webhook's `secrets`, `forward_url` and `forward_timeout` apply at once; a change to anything else is logged and waits for the next start. An invalid configuration is logged and the previous one stays.

| Key | Default | Meaning |
| --- | --- | --- |
| `node` | `POD_NAME`, else the host name | This node's ID in routes, and the inbox `<push_prefix>.<node>` on which it receives pushes. A NATS subject token: no `.`, `*`, `>` or spaces; in the default, such characters become `-`. Unique in the cluster. |
| `listen.tcp` | `:7000` | Raw TCP for native apps. Empty turns it off. |
| `listen.ws` | `:7001` | WebSocket, on every path. Empty turns it off. |
| `listen.allowed_origins` | none | Browser origins allowed to upgrade, such as `https://app.example.com`, or `"*"`. Requests without an `Origin`, as native apps send, and same-origin requests are always allowed. |
| `tls.cert_file`, `tls.key_file`, `tls.certificates` | none | Serve TLS on both listeners; certificates reload when their files change ([mint](https://github.com/luminyra/mint)). |
| `auth.issuer` | required | ward's `issuer` setting, the tokens' `iss`. |
| `auth.audience` | required | The app IDs whose tokens are accepted, the tokens' `aud`; no `:` in them. |
| `auth.jwks_url` | required | ward's `/.well-known/jwks.json`. |
| `auth.jwks.ttl`, `min_refresh`, `max_stale`, `allow_http` | `1h`, `1m`, `1h`, false | Key caching ([seal](https://github.com/luminyra/seal)); `allow_http` permits a plain `http` URL outside loopback. |
| `auth.algorithms` | RS256, ES256, EdDSA | Accepted signing algorithms. |
| `auth.leeway` | `30s` | Allowed clock skew. |
| `auth.query_parameter` | `access_token` | Query parameter that may carry a browser's token; `"-"` turns it off. |
| `nats.url` | `nats://127.0.0.1:4222` | NATS servers, comma-separated. |
| `nats.creds_file` | none | NATS credentials file. |
| `nats.rpc_prefix` | `im.rpc` | Requests go to `<rpc_prefix>.<subject>`. |
| `nats.push_prefix` | `im.push` | Node inboxes are `<push_prefix>.<node>`. |
| `routes.bucket` | `moor_routes` | JetStream key-value bucket of the routes; created if missing. Needs NATS 2.11 or later. |
| `routes.replicas` | 1 | Replicas of the bucket. |
| `routes.ttl` | `2m` | Lease of a route; refreshed every third. |
| `services` | none | `[{id, name, subject, timeout}]`: `id` is 1 to 65535, the high 16 bits of the commands; `name` labels metrics; `subject` defaults to `name`; `timeout` defaults to `5s` and is at most `connections.handler_timeout`. |
| `limits.rate`, `limits.burst` | 20, 40 | Requests per second per session, and the burst after a quiet period. `rate: 0` turns the limit off. |
| `limits.max_sessions` | 1000000 | Sessions whose buckets a node remembers; the least recently used are forgotten. |
| `connections.idle_timeout` | `90s` | Closes a connection that sends nothing for this long. |
| `connections.auth_timeout` | `10s` | Time for the TLS handshake and the Auth frame. |
| `connections.write_timeout` | `10s` | Bounds each write to a client. |
| `connections.handler_timeout` | `30s` | Bounds each request, own commands included. |
| `connections.max_frame_bytes` | 65536 | Largest payload a client may send. |
| `connections.queue_size` | 256 | Frames waiting for a slow client before its connection closes. |
| `connections.max_concurrency` | 128 per CPU | Requests handled at once across connections. |
| `drain.rate` | spread over 80% of the shutdown time | Connections per second asked to reconnect when the node stops. |
| `drain.hint` | none | Text of those Close frames, such as another address. |
| `webhook.address` | none | Listener for ward's webhooks, such as `:8080`. Empty turns webhooks off. Must differ from `admin.address`. |
| `webhook.path` | `/hooks/ward` | Path ward posts to. |
| `webhook.secrets` | required with an address | ward's webhook secrets (`whsec_…`); any one may match, so list the new one while rotating. |
| `webhook.forward_url` | none | Receives every verified webhook as it came. |
| `webhook.forward_timeout` | `8s` | Bounds the forwarded request; ward waits 10s. |
| `admin.address` | `127.0.0.1:9901` | Probes, metrics and status. |
| `admin.allow_remote` | false | Serves `/status` to peers that are not on the loopback interface; probes and metrics are always served. |
| `admin.disabled` | false | Turns the admin listener off. |
| `log.level`, `log.format` | `info`, `json` | `debug` logs every connection and failed request. |
| `telemetry` | none | `otlp_endpoint`, `otlp_insecure`, `otlp_logs`, `trace_sample_ratio`, `metric_interval`, `prometheus`; see [obs](https://github.com/luminyra/obs). |
| `lifecycle` | `shutdown_timeout: 30s` | `start_timeout`, `drain_delay`, `shutdown_timeout`, …; see [srv](https://github.com/luminyra/srv). |

A complete file:

```yaml
listen:
  tcp: :7000
  ws: :7001
  allowed_origins: [https://chat.example.com]
tls:
  cert_file: /etc/pier/tls.crt
  key_file: /etc/pier/tls.key
auth:
  issuer: https://auth.example.com
  audience: [01J9ZQ4M3V6B7N8P9R0S1T2U3W]
  jwks_url: https://auth.example.com/.well-known/jwks.json
nats:
  url: nats://nats-0.nats:4222,nats://nats-1.nats:4222,nats://nats-2.nats:4222
  creds_file: /etc/pier/nats.creds
routes:
  replicas: 3
services:
  - {id: 1, name: chat, timeout: 5s}
  - {id: 2, name: contacts, subject: contacts.v1, timeout: 3s}
  - {id: 3, name: calls, timeout: 2s}
limits:
  rate: 20
  burst: 40
webhook:
  address: :8080
  secrets: ["${WARD_WEBHOOK_SECRET}"]
  forward_url: http://chat-api.internal/hooks/ward
admin:
  address: :9901
lifecycle:
  shutdown_timeout: 2m
drain:
  hint: reconnect
```

## Client protocol

This is what an app developer needs to talk to pier. Every frame, on both transports, is moor's: a 16-byte header and an opaque payload, usually a protobuf message of your own.

### Connecting

- **TCP** (native apps): connect to `listen.tcp`, with TLS when pier is configured for it. Frames follow each other with no other framing: read 16 bytes, then `length` bytes.
- **WebSocket** (browsers, and native apps that prefer it): open `ws://` or `wss://` on `listen.ws`, any path. Each binary message carries exactly one frame; text messages are refused.

Put pier behind an L4 (TCP) load balancer. A connection is meant to last hours; send pings to keep it, as below.

### Frames

| Offset | Size | Field | Meaning |
| --- | --- | --- | --- |
| 0 | 1 | version | `1` |
| 1 | 1 | kind | See below. |
| 2 | 2 | flags | `0x0001` on a Response: it is an error. Send 0. |
| 4 | 4 | command | High 16 bits: the service. Low 16 bits: the method. |
| 8 | 4 | id | Matches a Request with its Response and a Ping with its Pong. 0 means none. |
| 12 | 4 | length | Payload length, at most `connections.max_frame_bytes` (64 KiB) from the client. |
| 16 | length | payload | Opaque bytes. |

Integers are big-endian. Kinds: 1 Auth, 2 AuthOK, 3 Ping, 4 Pong, 5 Request, 6 Response, 7 Push, 8 Close, 9 Refresh. Ignore frames of kinds you do not know. The details, such as the layout of AuthOK and Close, are in [moor's wire format](https://github.com/luminyra/moor#wire-format).

### Signing in

The client signs in to ward first and gets an access token and a refresh token. Native apps should tell ward their `deviceId` and `platform` at sign-in, so that the token carries them; pier keys the connection by that device, and a second connection of the same device to the same app replaces the first (Close reason 3, `replaced`). A token without a device, as browsers have, uses its session as the device.

- Over **TCP**, the first frame is Auth, with the access token as its payload.
- Over **WebSocket**, send the token in an `Authorization: Bearer` header of the upgrade request, or, from a browser, in the `access_token` query parameter (`auth.query_parameter`), or open the socket without either and send an Auth frame first. A token in the URL may end up in proxy logs; prefer the Auth frame when you can. An invalid token in the upgrade request is refused with HTTP 401.

pier answers with AuthOK, whose payload holds the idle timeout in milliseconds, the server time and the session ID (ward's `sid`), or with Close reason 1, `unauthorized`. Send nothing else before AuthOK.

### Keeping the connection

Send a Ping, with any ID, when nothing else has been sent for a third of the idle timeout that AuthOK gives (90 seconds by default, so every 30 seconds); pier answers with a Pong of the same ID. Any other frame counts too, so skip pings while traffic flows. pier never pings, so a mobile app decides when its radio wakes. A connection that sends nothing for the idle timeout is closed with reason 8, `idle`. While a request is being forwarded, the next frames of that connection, pings included, wait for it.

### Refreshing the token

ward's access tokens last minutes. Shortly before the token's `exp`, say a minute before, get a new access token from ward with the refresh token and send it in a Refresh frame with a non-zero ID. pier answers with a Response of the same ID: on success its 8-byte payload is the new expiry in Unix milliseconds; on failure it carries the flag `0x0001` and an [error payload](#errors), and the connection stays as it was, so retry with another token before the old one expires. The new token must be for the same user, device, session, platform and app, or the refresh fails with `MOOR_IDENTITY_CHANGED`. A connection whose token expires without a refresh is closed with reason 2, `expired`: get a new token and reconnect.

### Requests and responses

A Request names a command and carries your payload. pier forwards it to the service that the command's high 16 bits name, and answers with a Response of the same command and ID, with the service's reply as the payload. A Request with ID 0 is forwarded but gets no Response, even when it fails. Requests on one connection are forwarded one at a time, in order, so the backend sees them in the order you sent them.

Service 0 is pier's own:

| Command | Name | Payload | Response |
| --- | --- | --- | --- |
| `0x00000001` | SetBackground | One byte: `1` when the app goes to the background, `0` when it comes back. | Empty. |

Tell pier when an iOS or Android app goes to the background with its socket still open, and when it comes back, so that backends send offline push notifications instead of frames nobody sees. A new connection starts in the foreground, so a client that reconnects in the background says so again.

### Errors

A failed Response has the flag `0x0001` and a JSON payload:

```json
{"code":"NOT_FOUND","message":"No such chat."}
```

`code` is always there; `message` is present only when the backend gave a message meant for end users. Backends choose their own codes; pier's are:

| Code | Meaning | What the client should do |
| --- | --- | --- |
| `PIER_UNKNOWN_SERVICE` | No service has the command's high 16 bits. | Fix the command, or update the app. |
| `PIER_UNKNOWN_COMMAND` | Service 0 has no such method. | Fix the command. |
| `PIER_BAD_REQUEST` | A service 0 command's payload is malformed. | Fix the payload. |
| `PIER_RATE_LIMITED` | The session sent more than `limits.rate` requests a second. | Slow down and retry later. |
| `PIER_UNAVAILABLE` | No instance of the service is running, or NATS is unreachable. | Retry with backoff. |
| `PIER_TIMEOUT` | The service did not answer within its timeout. The request may still have been processed. | Retry only if it is idempotent. |
| `PIER_TOO_LARGE` | The request or the reply is larger than NATS carries (1 MiB by default). | Send less. |
| `PIER_UNAUTHORIZED` | A Refresh frame's token is invalid or expired. | Get a new token. |
| `MOOR_IDENTITY_CHANGED` | A Refresh frame's token is someone else's. | Sign in again. |
| `INTERNAL` | The backend failed without saying how. | Retry with backoff. |

### Pushes

Backends send Push frames with a command and payload of their choosing; pier passes them on. Pushes are delivered at most once: a client that reconnects, or sees a gap in a conversation's sequence numbers, fetches what it missed over HTTP.

### Close reasons

pier closes a connection with a Close frame whose payload is a 2-byte reason and a short text. The Reconnect column says whether the client should connect again on its own. A client that wants to sign out sends Close itself.

| Reason | Name | Reconnect | Client should |
| --- | --- | --- | --- |
| 0 | normal | no | Stop; the connection ended on purpose. |
| 1 | unauthorized | no | Sign in again; the token was refused. |
| 2 | expired | yes | Get a fresh token and reconnect. Refresh in band to avoid this. |
| 3 | replaced | no | Not reconnect: the same device connected again. |
| 4 | kicked | no | Follow the text. |
| 5 | device-limit | no | Not used by pier; ward enforces sign-in policy. |
| 6 | reconnect | yes | Reconnect now through the load balancer, after a small random delay; the node is draining. |
| 7 | overloaded | yes | Reconnect with exponential backoff and jitter; the client read too slowly. |
| 8 | idle | yes | Reconnect, and ping more often. |
| 9 | protocol | no | Report a bug; the client broke the frame format. |
| 500 | session ended | no | Sign in again. ward ended the session; the text is `session ended: ` and ward's reason, such as `logout`, `revoked`, `password_changed` or `user_disabled`. |
| 501 | user deleted | no | Sign out; the account is gone. |
| 502 | user disabled | no | Sign out; the operator disabled the account. |

Treat other reasons from 10 to 99 and from 500 to 999 as terminal, and those from 100 to 499 as "reconnect with backoff".

## Backend guide

A backend is any process on the NATS cluster that answers a service's subject. pier needs nothing else from it, and redeploying a backend never touches pier.

### Answering requests

Requests for service `{id: 1, name: chat}` arrive on `im.rpc.chat`, as [dove](https://github.com/luminyra/dove) requests: the payload is the client's, unchanged, and the headers say who sent it.

| Header | Value |
| --- | --- |
| `Pier-User` | The user ID, the token's `sub`. Push and kick by `<Pier-App>:<Pier-User>`, as [below](#pushing-to-devices). |
| `Pier-Session` | The session ID, the token's `sid`. |
| `Pier-Device` | The device ID, the token's `device_id`, or the session ID without one. |
| `Pier-Platform` | The token's `platform`, such as `ios`; absent without one. |
| `Pier-App` | The app ID the token was issued for, its `aud`. |
| `Pier-Command` | The full 32-bit command, in decimal. |
| `Pier-Method` | Its low 16 bits, in decimal. |
| `Pier-Request-Id` | A unique ID of this request, also the message ID; log it. |
| `Pier-Node` | The pier node that holds the connection. |
| `Pier-Transport` | `tcp` or `ws`. |
| `traceparent`, `tracestate` | W3C trace context of pier's span. |

pier has verified the token: trust these headers, and make sure that only pier and your services can publish on `im.rpc.>` (NATS accounts or permissions). Answer with a `dove.Responder` in a queue group, so that the replicas of a service share the requests:

```go
exchange, err := dovenats.NewExchange(dovenats.ExchangeConfig{Conn: nc, Prefix: "im.rpc"})
if err != nil {
	return err
}
calls, err := exchange.Answer("chat", "chat") // subject, queue group
if err != nil {
	return err
}
responder := dove.NewResponder(calls, func(ctx context.Context, req dove.Message) (dove.Message, error) {
	user := req.Headers["Pier-User"]
	switch req.Headers["Pier-Method"] {
	case "1": // SendMessage
		var msg chatv1.SendMessage
		if err := proto.Unmarshal(req.Payload, &msg); err != nil {
			return dove.Message{}, errs.New("bad message", errs.Code.Attr("INVALID_ARGUMENT"))
		}
		ack, err := chat.Send(ctx, user, &msg)
		if err != nil {
			return dove.Message{}, err // its errs.Code, or INTERNAL, reaches the client
		}
		return dove.Message{Payload: must(proto.Marshal(ack))}, nil
	}
	return dove.Message{}, errs.New("unknown method", errs.Code.Attr("UNIMPLEMENTED"))
}, dove.ResponderConfig{Concurrency: 64, Middleware: []dove.Middleware{oteldove.ResponderMiddleware(ins)}})
app.Add(srv.Serve("chat-rpc", responder))
```

An error's outermost `errs.Code` becomes the client's `code`, and its `errs.Public` the `message`; an error without a code is `INTERNAL`. Answer within the service's `timeout`, or the client gets `PIER_TIMEOUT` while your handler may still finish: make handlers idempotent where clients retry, for example by a client-chosen message ID. A responder that stops gracefully answers what it has already received, so rolling restarts lose nothing.

### Pushing to devices

Backends push with a `moor.Router` that shares pier's route bucket and push prefix; they need no node IDs, which the routes name.

pier keys every connection by **app and user**: moor's user is `<app>:<user>`, the `Pier-App` and `Pier-User` headers joined by a colon, such as `01J9ZQ4M3V6B7N8P9R0S1T2U3W:0193c1d2-…`. ward lets several apps share one pool of users, so the same user ID signs in to each of them; with the app in the key, a backend of one app reaches only that app's devices, a device signing in to one app does not replace its connection to another, and ward's webhooks for one app close only that app's connections. So every `moor.Target`, `Lookup` and route that a backend handles names `app + ":" + user`, never the bare user ID:

```go
nc, err := natsgo.Connect(natsURL)
if err != nil {
	return err
}
js, err := jetstream.New(nc)
if err != nil {
	return err
}
locator, err := moornats.NewLocator(ctx, moornats.Config{JetStream: js, Bucket: "moor_routes"}) // routes.bucket
if err != nil {
	return err
}
direct, err := dovenats.NewDirect(dovenats.DirectConfig{Conn: nc, Prefix: "im.push"}) // nats.push_prefix
if err != nil {
	return err
}
router := &moor.Router{Locator: locator, Publisher: direct}

// In a request handler: the app, the sender and the sender's session.
app, sender, senderSession := req.Headers["Pier-App"], req.Headers["Pier-User"], req.Headers["Pier-Session"]

// A new message for bob's devices in this app, and for the sender's other
// devices in it, except the connection that sent it:
err = router.Deliver(ctx, moor.Frame{Kind: moor.KindPush, Command: cmdNewMessage, Payload: body},
	moor.Target{User: app + ":" + "bob"},
	moor.Target{User: app + ":" + sender, Except: senderSession},
)
```

A target of the bare user ID matches no connection, so nothing is delivered. In the route bucket, moor's NATS locator keeps keys of letters, digits, `-` and `_` as they are and stores others, such as these with their `:`, as `=` and their base64url; backends never see that, as they pass and get the plain `<app>:<user>`.

`Deliver` looks up the routes, publishes one message to each node that holds a selected connection, and returns; delivery is at most once. Store every message first and number it per conversation, for example with [ordo](https://github.com/luminyra/ordo), so that clients fill gaps. `router.Kick(ctx, moor.Reason(500), "…", moor.Target{User: app + ":" + user})` closes connections the same way.

`locator.Lookup(ctx, app+":"+user)` returns the user's routes in that app, with `Platform`, `Session`, `Node` and `Background`: when no route is in the foreground, send an offline push notification, for example with [beam](https://github.com/luminyra/beam) and the tokens ward holds. `locator.Watch` reports every change, for presence, of every app: a route's `User` is the key, so split it at the first `:` (app IDs hold none) and skip other apps' routes.

### Hearing from ward

ward posts to one webhook URL per app. Point it at pier's webhook listener, which should be reachable from ward only:

```sh
curl -s "${admin[@]}" -d '{"url":"http://pier.chat.svc:8080/hooks/ward"}' "$base/v1/apps/${app}:setWebhook"
# {"app":{...},"secret":"whsec_..."}
```

and put the secret in `webhook.secrets`; with several apps in `auth.audience`, point each app's webhook at pier and list each secret. pier verifies each webhook ([Standard Webhooks](https://www.standardwebhooks.com), with [hail](https://github.com/luminyra/hail)) and, for apps in `auth.audience`, closes connections of the event's `appId` on every node, by the key `<appId>:<userId>`:

| Webhook | pier closes |
| --- | --- |
| `session.ended` | The session's connections, with reason 500 and ward's reason in the text. |
| `user.deleted` | All of the user's connections to the app, with reason 501. |
| `user.updated` with `disabled: true` | All of the user's connections to the app, with reason 502. |

A webhook never closes another app's connections. Apps that share a pool of users each hear of every change to its users, so a user deleted or disabled in the pool gets one webhook per app, and each closes that app's connections.

Since the app has only the one URL, set `webhook.forward_url` to your backend's own receiver: pier passes every verified webhook on unchanged, body and `Webhook-*` headers, so the backend can verify it with the same secret, and answers ward with the backend's status. A backend that fails, answers 5xx or takes longer than `forward_timeout` makes pier answer 502, so ward retries; a failed kick makes pier answer 503. Retries are harmless: closing a closed session does nothing.

## Operating

**Nodes.** Run several pier nodes behind an L4 load balancer, each with a unique `node`; on Kubernetes, `POD_NAME` from the downward API gives a StatefulSet's or Deployment's pod name. Clients reconnect to any node. Routes live in the JetStream bucket with a lease, so a node that dies leaves routes that lapse within `routes.ttl`.

**Drain.** On `SIGTERM` pier withdraws readiness, refuses new connections with reason 6, `reconnect`, and asks its clients to reconnect, at `drain.rate` connections per second or spread over 80% of the time left in `lifecycle.shutdown_timeout`, with `drain.hint` as the text. Set `shutdown_timeout`, and the platform's grace period, long enough to move every client without a thundering herd: at 1,000 connections per second, 100,000 connections take 100 seconds. Each connection removes its route as it ends.

**Readiness.** `GET /readyz` on the admin address is 200 while the node takes connections and NATS is connected; `/livez` stays 200 while draining. `GET /status`, from loopback unless `admin.allow_remote`, shows the node, its connections and services.

**Scaling.** One node holds hundreds of thousands of idle connections (moor measures about 10 KB each); requests cost one NATS round trip. Scale backends independently: each is a queue group.

**Metrics** (Prometheus on `/metrics`, or OTLP), none labeled by user, app or session:

| Metric | Labels | Meaning |
| --- | --- | --- |
| `moor_connections` | `moor_transport`, `moor_platform` | Admitted connections; `moor_platform` is `ios`, `android`, `macos`, `windows`, `web`, `linux`, `other` or `unknown`. |
| `moor_connections_pending` | | Connections still authenticating. |
| `moor_connection_duration_seconds` | `moor_transport`, `moor_close_reason` | How long connections lasted, by why they ended. |
| `moor_connection_events_total` | `moor_event`, `moor_close_reason`, `moor_transport` | `connected`, `disconnected`, `refused`, `overflow` and `refresh-failed`. |
| `moor_messages_dropped_total` | | Pushes this node's inbox dropped because it fell behind. |
| `pier_request_duration_seconds` | `service`, `code` | Every request, `code` being `OK`, a pier code or the backend's. |
| `pier_kicks_total` | `event` | Connections closed by ward's webhooks, by webhook type. |
| `pier_webhooks_total` | `event`, `status` | Webhooks received and the status answered. |
| `go_*` | | Go runtime memory, allocations, goroutines, GC goal and limits, as the OpenTelemetry conventions name them. |

The connection metrics come from [otelmoor](https://github.com/luminyra/obs/tree/main/otelmoor), so every moor-based service reports them under the same names.

**Traces.** Each forwarded request gets a client span, `request <subject>`, from `oteldove.Requester`, and its trace context travels in the request headers; `oteldove.ResponderMiddleware` on the responder continues it as a server span.

**Logs.** JSON by default; with `telemetry.otlp_logs` and an endpoint, each record also goes to the collector, linked to its trace. At `debug`, pier logs each connection and disconnection with the user, as `<app>:<user>`, device, session and reason, and each failed request; unavailable backends and timeouts are logged at `warn`.

## Development

pier needs Go 1.27 and builds against the other Luminyra modules through the workspace's `go.work`, which the Makefile finds by itself. A standalone checkout builds once the module versions it requires (moor v0.3.0, dove v0.4.0, obs otelmoor v0.1.0) are released.

```sh
make check   # Formatting, module, vet and go fix checks; race tests with at least 90% coverage
make run     # Run pier with examples/pier.yaml, or CONFIG=<file>
make build   # bin/pier
make image   # The pier:dev image, built from the workspace root
make help    # Every target
```

The tests run pier in process against an embedded NATS server with JetStream, with tokens signed by a test key served as a JWKS: they connect over TCP, TLS and WebSocket, forward requests to a responder, map its errors, refresh tokens, set the background flag, push through a backend's `moor.Router`, keep two apps of one shared pool of users apart, close a session and a user by signed webhooks and drain. The examples are tested too.

## License

[MIT](LICENSE)
