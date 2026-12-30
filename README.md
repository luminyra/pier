<img align="right" src="https://images.luminyra.dev/luminyra/github/pier/logo-v5.webp" alt="A wooden pier with coral lines tied to its posts." width="96" height="96">

# pier

pier is the long-connection gateway of an instant messaging platform. Android, iOS, macOS, Windows and web clients stay connected to a pier node for hours; pier checks who they are, keeps the connection alive, hands each request to the backend service that owns it over NATS, and lets any backend push frames to any device. It never looks inside a request or a push, so backends change their messages without redeploying pier.

- **Thin by design.** The high 16 bits of a command name a service, configured in one TOML file; pier forwards the payload untouched to `<rpc_prefix>.<subject>` with NATS request and reply, and returns the answer. Frames of one connection are forwarded one at a time, so a user's messages reach the backend in the order they were sent.
- **ward's tokens.** Connections authenticate with [ward](https://github.com/luminyra/ward) access tokens, checked with [ward's SDK](https://github.com/luminyra/ward/tree/main/sdk/go) against its keys, and refresh them in band. ward's events, from NATS or by webhook, close the connections of ended sessions and of deleted or disabled users at once.
- **One identity for backends.** pier forwards the caller in the signed `Identity-*` headers of [seal/pass](https://github.com/luminyra/seal/tree/main/pass), the same headers [quay](https://github.com/luminyra/quay) signs over HTTP, so a backend reads who is calling one way on both paths.
- **Push from anywhere.** A backend delivers to a user's devices with a `moor.Router` on the same NATS cluster, whichever node holds them, and sees which devices are online and which apps are in the background.
- **Apps kept apart.** Connections are keyed by app and user, so apps that share ward's pool of users never reach, replace or close each other's connections.
- **Two transports, one frame format.** Raw TCP for native apps, WebSocket for browsers, optionally behind TLS, built on [moor](https://github.com/luminyra/moor).
- **Operable.** Rate limits per session, graceful drain that moves clients to other nodes at a bounded rate, Prometheus metrics, traces, structured logs, and hot reload of services and limits.

<p align="center"><img src="https://images.luminyra.dev/luminyra/github/pier/cover-v4.webp" alt="A mooring line stays looped around a red bollard as the water moves." width="640"></p>

**Client SDKs** · [TypeScript](sdk/typescript) · [Swift](sdk/swift) · [Kotlin](sdk/kotlin)

Use these clients for WebSocket authentication, requests and push. Use a Ward user token for the connection. Backends send pushes through the [Go SDK](sdk/go).

The unified SDK Generator packages these existing clients as runtime-only SDKs
through [`scripts/generate-sdk.sh`](scripts/generate-sdk.sh). Pier forwards
opaque application payloads, so the generated packages expose frame handling,
generic byte-payload operations, heartbeat, and close/error types only. They do
not invent typed business methods or payload models. The manifest includes TCP
and WebSocket as server transports, while the client sources currently provide
WebSocket adapters only. See [the runtime boundary](docs/sdk-runtime.md) for
the target layout and generation contract.

## Contents

- [Status](#status) · [Quick start](#quick-start) · [Commands](#commands) · [Configuration](#configuration)
- [Managed gateways](#managed-gateways)
- [Connection limits](#connection-limits)
- [Client protocol](#client-protocol) · [Backend guide](#backend-guide) · [Operating](#operating) · [Development](#development)

## Status

Released as v0.x. The configuration and the error codes may still change before 1.0; the frame format is moor's version 1, which is stable.

```sh
go install github.com/luminyra/pier/cmd/pier@latest
```

## Quick start

<p align="center"><a href="https://images.luminyra.dev/luminyra/github/pier/demo-v4.webp"><img src="https://images.luminyra.dev/luminyra/github/pier/demo-v4.webp" alt="After authentication pier forwards a command over NATS. The reply and a separate device push can arrive in either order." width="760"></a></p>

NATS and pier run in Docker; an example chat backend, which also stands in for ward, and an example client run on the host. From the `pier` directory:

```sh
make image                                   # builds pier:dev from the workspace
docker compose -f examples/compose.yaml up   # nats:2.12.15-alpine with JetStream, and pier
go run ./examples/backend                    # answers service 1 over NATS, serves a JWKS and dev tokens on :9000
go run ./examples/client -text hello         # signs in over TCP, sends one message
```

The client prints:

```text
connected, session s-ada-cli, ping every 30s
push 0x18001: ada: hello
response: sent
```

The backend answered the request (command `0x00010001`, service 1, method 1) with `sent` and pushed `ada: hello` to every device of `ada` in the app `demo`, the target `demo:ada`, through a `moor.Router`; the push may arrive before or after the response. Without Docker, run `nats-server -js` and `make run`, which uses [examples/pier.toml](examples/pier.toml), instead of the compose file. `curl localhost:9901/metrics` shows pier's metrics.

## Commands

| Command | Does |
| --- | --- |
| `pier -config pier.toml` | serves with a local policy from the file, Consul and environment |
| `pier control -config control.toml` | runs the private control API without client listeners |
| `pier gateway -config gateway.toml` | serves clients with the shared policy from JetStream |
| `pier check -config pier.toml` | validates the configuration without serving or contacting anything; exit status 2 on error |
| `pier version` | prints the version |

## Configuration

Durations are written like `500ms`, `5s` or `2m`. Decoding is strict: an unknown key is an error, and every problem is reported at once with its field, such as `services[1].subject`.

`PIER_CONFIG` names the file when `-config` does not, and `${NAME}` in the file is replaced from the environment, which keeps secrets out of it. Most settings can be overridden by `PIER_` variables, such as `PIER_NATS_URL`, `PIER_NODE` or `PIER_AUTH_IDENTITY_SECRET`; `pier -h` lists them. With `PIER_CONSUL_KEY` set, pier reads the TOML document from that Consul key first (`PIER_CONSUL_ADDR`, `PIER_CONSUL_TOKEN`), and the file and the environment override it.

pier reloads when the file or the Consul key changes, and on `SIGHUP`. `services`, `limits`, `auth.identity` (its file is read again) and `ward.webhook.secrets` and `app_secrets` apply at once; a change to anything else is logged and waits for the next start. An invalid configuration is logged and the previous one stays.

| Key | Default | Meaning |
| --- | --- | --- |
| `node` | `POD_NAME`, else the host name | This node's ID in routes, and the inbox `<push_prefix>.<node>` on which it receives pushes. A NATS subject token: no `.`, `*`, `>` or spaces; in the default, such characters become `-`. Unique in the cluster. |
| `listen.tcp` | `:7000` | Raw TCP for native apps. Empty turns it off. |
| `listen.ws` | `:7001` | WebSocket, on every path. Empty turns it off. |
| `listen.allowed_origins` | none | Browser origins allowed to upgrade, such as `https://app.example.com`, or `"*"`. Requests without an `Origin`, as native apps send, and same-origin requests are always allowed. |
| `listen.trusted_proxies` | none | Addresses and CIDR prefixes of the gateways in front of `listen.ws`, such as quay. The one `Identity-Client-Ip` header of their requests says which client a connection is of; without it the request is refused with 403. No other header is read, and none of another peer. See [Connection limits](#connection-limits). |
| `tls.cert_file`, `tls.key_file`, `tls.certificates` | none | Serve TLS on both listeners; certificates reload when their files change ([mint](https://github.com/luminyra/mint)). |
| `auth.issuer` | required | ward's `issuer` setting, its public URL and the tokens' `iss`. Only access tokens (`typ` `at+jwt`) pass, with ward's keys from `<issuer>/.well-known/jwks.json`. |
| `auth.apps` | required | The app IDs whose tokens are accepted, the tokens' `aud`; no `:` in them. |
| `auth.jwks_url` | `<issuer>/.well-known/jwks.json` | Where to fetch ward's keys instead, such as ward's address inside the cluster. |
| `auth.jwks.ttl`, `min_refresh`, `max_stale`, `allow_http` | `1h`, `1m`, `1h`, false | Key caching ([seal](https://github.com/luminyra/seal)); `allow_http` permits a plain `http` URL outside loopback. |
| `auth.leeway` | `30s` | Allowed clock skew. |
| `auth.query_parameter` | `"-"` | Query parameter that may carry a browser's token; `"-"` turns it off. |
| `auth.identity.secret`, `secret_file` | none | Signs the `Identity-*` headers of forwarded requests: base64 of at least 32 bytes, such as `openssl rand -base64 48`, the value backends list in the ward SDK's `gateway_secrets` and the one quay (v0.4.0 and later) takes in its own `auth.identity.secret`, so one secret serves both gateways. The file is read again on every reload. Without one the headers go unsigned. |
| `nats.url` | `nats://127.0.0.1:4222` | NATS servers, comma-separated. |
| `nats.creds_file` | none | NATS credentials file. |
| `nats.rpc_prefix` | `im.rpc` | Requests go to `<rpc_prefix>.<subject>`. |
| `nats.push_prefix` | `im.push` | Node inboxes are `<push_prefix>.<node>`. |
| `routes.bucket` | `moor_routes` | JetStream key-value bucket of the routes; created if missing. Needs NATS 2.11 or later. |
| `routes.replicas` | 1 | Replicas of the bucket. |
| `routes.ttl` | `2m` | Lease of a route; refreshed every third. |
| `services` | none | `[[services]]` tables of `id`, `name`, `subject` and `timeout`: `id` is 1 to 65535, the high 16 bits of the commands; `name` labels metrics; `subject` defaults to `name`; `timeout` defaults to `5s` and is at most `connections.handler_timeout`. |
| `limits.rate`, `limits.burst` | 20, 40 | Requests per second per session, and the burst after a quiet period. `rate = 0` turns the limit off. |
| `limits.max_sessions` | 1000000 | Sessions whose buckets a node remembers; the least recently used are forgotten. |
| `connections.idle_timeout` | `90s` | Closes a connection that sends nothing for this long. |
| `connections.auth_timeout` | `10s` | Time for the TLS handshake and the Auth frame. |
| `connections.write_timeout` | `10s` | Bounds each write to a client. |
| `connections.handler_timeout` | `30s` | Bounds each request, own commands included. |
| `connections.max_frame_bytes` | 65536 | Largest payload a client may send, and largest answer of a backend that is passed on: a larger one fails with `PIER_TOO_LARGE`, and the connection goes on. |
| `connections.queue_size` | 256 | Frames waiting for a slow client before its connection closes. |
| `connections.max_concurrency` | 128 per CPU | Requests handled at once across connections. |
| `connections.max_total` | 10000 | Connections of this node, signed in or not. 0 is no limit, here and below. |
| `connections.max_waiting` | 1000 | Connections that have not signed in; below `max_total`, which leaves the rest to those who have. |
| `connections.max_waiting_per_source`, `max_waiting_per_network` | 20, 60 | Those of one source, and of one IPv6 /56. |
| `connections.max_per_source`, `max_per_network` | 200, 600 | Signed-in connections of one source, and of one IPv6 /56. |
| `connections.max_per_user` | 10 | Connected devices of one user or machine of an app. |
| `drain.rate` | spread over 80% of the shutdown time | Connections per second asked to reconnect when the node stops. |
| `drain.hint` | none | Text of those Close frames, such as another address. |
| `ward.token_ttl` | `15m` | ward's `tokens.access_ttl`: how long pier refuses the tokens of sessions that ended and users that were disabled or deleted. |
| `ward.events.disabled` | false | Stops consuming ward's events from NATS. |
| `ward.events.stream` | `WARD_EVENTS` | ward's JetStream stream. pier waits for it to exist. |
| `ward.events.subject_prefix` | `ward.events` | ward's `nats.subject_prefix`. |
| `ward.events.group` | `pier` | The durable consumer that pier's nodes share, and the start of the name of each node's own, `<group>-ended-<node>`. |
| `ward.webhook.address` | none | Listener for ward's webhooks, such as `:8080`, for a ward that does not publish to NATS. Empty turns webhooks off. Must differ from `admin.address`. |
| `ward.webhook.path` | `/hooks/ward` | Path ward posts to. |
| `ward.webhook.secrets` | none | Secrets (`whsec_…`) of webhooks that take the events of every app; list the new one too while rotating. |
| `ward.webhook.app_secrets` | none | Secrets of each app's own webhooks, by app ID: `{ "<app>" = ["whsec_…"] }`. A secret of one app passes no event of another. |
| `admin.address` | `127.0.0.1:9901` | Probes, metrics and status. |
| `admin.allow_remote` | false | Serves `/status` to peers that are not on the loopback interface; probes and metrics are always served. |
| `admin.console_app` | none | Ward operator app ID for Deck. Setting it enables `GET /v1/admin/status` on the admin listener. |
| `admin.console_role` | `pier.viewer` | App role for read access on a human access token from the operator app. |
| `admin.operator_role` | `pier.operator` | App role for control operations, device access and audit. Must differ from the viewer role on `pier control`. |
| `admin.audit_retention` | `2160h` | How long `pier control` keeps its audit log: 90 days. At least `1h`. |
| `discovery.enabled`, `.address`, `.consul`, `.name` | off, none, `http://127.0.0.1:8500`, `pier` | Registers `address`, the WebSocket listener as gateways and load balancers reach it, in Consul while pier is ready, with `protocol = http` in its metadata, and withdraws it before pier drains. See [disc](https://github.com/luminyra/disc). |
| `identity.enabled`, `.cert_file`, `.key_file`, `.ca_file`, `.trust_domain`, `.client_certs`, `.callers` | off, , , , `luminyra.internal`, `require`, all | pier's identity among the platform's services ([seal/workload](https://github.com/luminyra/seal/tree/main/workload)), in place of `tls`: the client listeners serve mutual TLS as `spiffe://<trust_domain>/pier`, offering HTTP/1.1 for WebSocket upgrades, for a gateway such as quay in front of pier, and pier reads ward's keys with its certificate. `client_certs = "optional"` also lets clients without a certificate connect. |
| `admin.disabled` | false | Turns the admin listener off. |
| `log.level`, `log.format` | `info`, `json` | `debug` logs every connection and failed request. |
| `telemetry` | none | `otlp_endpoint`, `otlp_insecure`, `otlp_logs`, `trace_sample_ratio`, `metric_interval`, `prometheus`; see [obs](https://github.com/luminyra/obs). |
| `lifecycle` | `shutdown_timeout = "30s"` | `start_timeout`, `drain_delay`, `shutdown_timeout`, …; see [srv](https://github.com/luminyra/srv). |

A complete file:

```toml
[listen]
tcp = ":7000"
ws = ":7001"
allowed_origins = ["https://chat.example.com"]

[tls]
cert_file = "/etc/pier/tls.crt"
key_file = "/etc/pier/tls.key"

[auth]
issuer = "https://auth.example.com"
apps = ["01J9ZQ4M3V6B7N8P9R0S1T2U3W"]
jwks_url = "http://ward.auth.svc:8080/.well-known/jwks.json"  # inside the cluster
jwks = { allow_http = true }

[auth.identity]
secret_file = "/etc/pier/identity"  # shared with the backends

[nats]
url = "nats://nats-0.nats:4222,nats://nats-1.nats:4222,nats://nats-2.nats:4222"
creds_file = "/etc/pier/nats.creds"

[routes]
replicas = 3

[limits]
rate = 20
burst = 40

# ward publishes its events to this NATS cluster (ward's nats.url); pier
# consumes them from the WARD_EVENTS stream.
[ward.events]
group = "pier"

[admin]
address = ":9901"

[lifecycle]
shutdown_timeout = "2m"

[drain]
hint = "reconnect"

[[services]]
id = 1
name = "chat"
timeout = "5s"

[[services]]
id = 2
name = "contacts"
subject = "contacts.v1"
timeout = "3s"

[[services]]
id = 3
name = "calls"
timeout = "2s"
```

## Managed gateways

Start `pier control -config control.toml` first. A minimal control configuration is:

```toml
node = "central"
auth = { issuer = "https://ward.example.com", apps = ["operations"] }
nats = { url = "tls://nats.example.com:4222", creds_file = "/run/secrets/control.creds" }
services = [{ id = 1, name = "chat" }]
admin = { address = "127.0.0.1:9901", console_app = "operations" }
```

Launch each client-facing instance with `pier gateway -config gateway.toml`. Use the usual gateway configuration including client audiences, local secrets and listeners. Use the same NATS account and `routes.bucket` as control, with separate credentials. Each gateway must have a **unique, stable** `node`. A running gateway holds its name with its heartbeat: a second process of that name does not start, and a gateway that finds another one under its name stops. A replacement with the same name inherits its drain setting. It starts at once after a clean stop, and waits up to 15 seconds after a crash or when it replaces a version that did not release its name, so leave `lifecycle.start_timeout` unset or above that. Plain `pier` without `control` has no such guard: two processes of one name take each other's consumer of what ward ended, and may miss revocations.

Control seeds the first release from its `services` and `limits` on an empty cluster. Later starts preserve the active release. Publish changes through the API and restart control for local setting changes. On managed gateways, file and Consul reloads still apply local secrets and leave the published policy in place. A cold start needs both the active release and the node's drain state from JetStream. Running gateways poll once per second, keep the last applied policy on synchronization failure and report their actual revision. They never take an older release from a NATS replica that lags behind, and report `error` when that lasts for ten seconds. A bucket restored from a backup has older releases too: restart the gateways to take its last one. If the releases bucket is deleted, restart control, which makes it anew from its own `services` and `limits`: its revisions count from 1 again in a later `history`, the time the bucket was made, and the gateways take them. Settings in a gateway's own `services` and `limits` that the release decides otherwise are logged as a warning. Ensure `connections.handler_timeout` on every gateway can accommodate the published timeouts.

**Deck and API.** Keep all admin listeners private. Point Deck to control and forward only the following endpoints under `/v1/admin/` with the human operator's Ward bearer token. Both viewer and operator can read the first two. Only operators can use the rest.

| Method and path | Contract |
| --- | --- |
| `GET status` | Cluster summary with `control: true` and `can_write`. |
| `GET cluster` | `nodes` and the ten most recent `releases`, newest first. A node is offline after 15 seconds without a heartbeat. Entries expire after five minutes. |
| `POST publish` | Supply the current `base` revision and complete `services` and `limits`. Returns the new `revision`. |
| `POST rollback` | Supply `base` and an older `revision`. Publishes that policy as a new revision. |
| `POST drain` | Supply `node` and `draining`. Draining stops admission and asks existing clients to reconnect at `drain.rate` per second (zero selects 100). Set `draining` to false to resume. |
| `GET devices?node=west&offset=0` | Live `total` and up to 100 `devices` in connection order. Entries may change between requests. |
| `POST kick` | Supply `node` and copy `user`, `device` and the opaque `connection` from the live list. A reconnect invalidates the previous handle, even for the same session. |
| `GET audit?before=&limit=` | Audit `events`, attempts and outcomes, newest first: `limit` of them, 100 by default and at most 500. Pass `next`, if there is one, as `before` for the page after. The last page also has up to 64 events of versions that kept no more. An unknown outcome means the acknowledgement was lost: check cluster or connection state before retrying. |

A publish request for service 1 (the high 16 bits of a command) looks like this:

```json
{
  "base": 1,
  "services": [{"id": 1, "name": "chat", "subject": "chat", "timeout_ms": 5000}],
  "limits": {"rate": 20, "burst": 5, "max_sessions": 1000000}
}
```

Use unique service IDs (1–65535) and names. An empty subject uses the name. A zero timeout selects 5000 ms. A zero session rate disables limiting, a zero burst selects one, and `max_sessions` must be positive. On HTTP 409 refresh the selected revision, node or connection. A successful write records intent. Verify each online gateway's `revision`, `error` and `applied_drain` against the desired release and `draining` before declaring rollout complete.

**NATS isolation.** Require TLS and separate, restricted credentials in production. The control channel relies on broker authorization. Reserve `pier.control.>`, the stream `<routes.bucket>_audit_log` and the four JetStream KV buckets `<routes.bucket>_releases`, `_drain`, `_nodes` and `_audit` for this cluster. Deny ordinary backends both publish and subscribe privileges on these subjects, their `$KV` data and corresponding JetStream management and read APIs. Preserve separate grants for existing business traffic and device routing.

Control provisions the buckets and the audit stream, writes releases, drain state and audit, reads cluster snapshots and sends commands. For the audit log it needs to create, update and look up the stream `<routes.bucket>_audit_log`, to create and read consumers in it, and to publish to `pier.control.<routes.bucket>.audit`. Where it may not make the stream, it logs a warning and keeps the last 64 events in the `_audit` bucket, as earlier versions did. A gateway needs bucket lookup, reads of releases and its drain state, and reads and heartbeat writes only of its own node key. Reading it takes publishing to `$JS.API.DIRECT.GET.KV_<routes.bucket>_nodes.$KV.<routes.bucket>_nodes.<key>`. Without that, as with permissions written for an earlier version, the gateway logs an error and starts without the guard of its name. Grant command subscription only to `pier.control.<routes.bucket>.<key>`, where `key` is the unpadded base64url encoding of the node name. Use private reply inboxes and scoped response permissions (NATS `allow_responses`). Do not give gateways permission to issue commands, publish policies or read audit history.

## Connection limits

Each node bounds its connections by `connections.max_*`. A source is an IPv4 address, or the /64 of an IPv6 address. As a home or an office may have 256 of those, the /56 they are in, a network, has limits of its own.

- **Before the sign-in** a connection counts against `max_waiting`, `max_waiting_per_source` and `max_waiting_per_network`, for `auth_timeout` at most. Once signed in it counts against `max_per_source`, `max_per_network` and `max_per_user` instead, so many users may share the address of a company or a carrier.
- **Nobody is kept out by those who wait.** When `max_waiting` are signing in, a new connection takes the place of the one that waits longest. So it does within a source and a network, which keeps one client from locking out the others behind its address. A client whose upgrade request carries a valid token never waits: on a full node it takes such a place too, and is refused only when all of `max_total` have signed in.
- **Where a connection comes from** is its peer, or what a gateway in `listen.trusted_proxies` says. Name the gateway there: without it, all its clients count as one source. Behind a load balancer that hides addresses and says nothing, set the limits per source and network to 0.
- **Too many devices of a user** refuse the new one and leave the others alone: closing the oldest would have two devices push each other out. A device that connects again is let in although its connection of before has not ended yet, up to twice `max_per_user` connections in all.
- **A refused client** should back off and try again. Before the upgrade it gets 429, or 503 for `max_total`, with `Retry-After`; after its Auth frame, or when another takes its place, a Close frame with reason 7 (overloaded) and the WebSocket close code 4007.
- **For operators**: `pier_connections_refused_total` counts refusals, the log sums them up once a minute at most, and `/status` shows under `admission` how many places are taken.

A connection takes a file descriptor of pier's, and two and two local ports of a gateway and a tunnel on the same machine. Set `max_total` to what the smallest of these allows.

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
- **Upgrade browser clients before deployment.** The default for `auth.query_parameter` is now `-`. Move clients to Auth frames or set `auth.query_parameter = "access_token"` explicitly for compatibility. Query credentials can appear in access logs.
- Over **WebSocket**, send the token in an `Authorization: Bearer` header (the scheme is case-insensitive) of the upgrade request, or explicitly enable a query parameter with `auth.query_parameter = "access_token"`, or open the socket without either and send an Auth frame first. A token in the URL may end up in proxy logs; prefer the Auth frame when you can. An invalid token in the upgrade request is refused with HTTP 401.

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
| `PIER_TOO_LARGE` | The request is larger than NATS carries (1 MiB by default), or the reply than that or `connections.max_frame_bytes`. | Send less, or ask for less, such as a smaller page. |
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
| 7 | overloaded | yes | Reconnect with exponential backoff and jitter: the client read too slowly, or there are [too many connections](#connection-limits). |
| 8 | idle | yes | Reconnect, and ping more often. |
| 9 | protocol | no | Report a bug; the client broke the frame format. |
| 500 | session ended | no | Sign in again. ward ended the session; the text is `session ended: ` and ward's reason, such as `logout`, `revoked`, `password_changed` or `user_disabled`. |
| 501 | user or machine deleted | no | Sign out; the account is gone. |
| 502 | user or machine disabled | no | Sign out; the operator disabled the account. |

Treat other reasons from 10 to 99 and from 500 to 999 as terminal, and those from 100 to 499 as "reconnect with backoff".

## Backend guide

A backend is any process on the NATS cluster that answers a service's subject. pier needs nothing else from it, and redeploying a backend never touches pier.

### Answering requests

Requests for service `{id: 1, name: chat}` arrive on `im.rpc.chat`, as [dove](https://github.com/luminyra/dove) requests: the payload is the client's, unchanged, and the headers say who sent it and how. The names, defaults and helpers are in [`github.com/luminyra/pier/api`](api), a module without dependencies.

| Header | Value |
| --- | --- |
| `Identity-Subject` | The user ID, the token's `sub`. Push and kick by `pier.UserKey(app, user)`, as [below](#pushing-to-devices). |
| `Identity-App` | The app ID the token was issued for, its `aud`. |
| `Identity-Session` | The session ID, the token's `sid`. |
| `Identity-Device` | The device ID, the token's `device_id`, or the session ID without one. |
| `Identity-Platform` | The token's `platform`, such as `ios`; absent without one. |
| `Identity-Issuer`, `Identity-Roles`, `Identity-Org`, `Identity-Org-Roles`, `Identity-Scopes` | The token's `iss`, roles, organization and scopes, when it has them. |
| `Identity-Auth-Method` | `jwt`. |
| `Identity-Signature` | `t=<seconds>,v1=<HMAC>` over the `Identity-*` headers, with `auth.identity.secret`; absent without one. |
| `Pier-Command` | The full 32-bit command, in decimal. |
| `Pier-Method` | Its low 16 bits, in decimal. |
| `Pier-Request-Id` | A unique ID of this request, also the message ID; log it. |
| `Pier-Node` | The pier node that holds the connection. |
| `Pier-Transport` | `tcp` or `ws`. |
| `traceparent`, `tracestate` | W3C trace context of pier's span. |

The `Identity-*` headers are those of [seal/pass](https://github.com/luminyra/seal/tree/main/pass), which [quay](https://github.com/luminyra/quay) also signs for HTTP requests. Give pier and the backends the same identity secret and read them with [ward's SDK](https://github.com/luminyra/ward/tree/main/sdk/go): `verifier.ReadIdentity(pass.MapCarrier(req.Headers))` checks the signature and that the app is one of the verifier's, and returns a `ward.Identity`. Without a secret, pier writes them unsigned; read them with `pass.Read` only where NATS accounts or permissions ensure that nothing but pier publishes on `im.rpc.>`. Answer with a `dove.Responder` in a queue group, so that the replicas of a service share the requests:

<!-- Uses github.com/luminyra/pier/api as pier, github.com/luminyra/ward/sdk/go as ward and github.com/luminyra/seal/pass. -->
```go
verifier, err := ward.NewVerifier(ward.VerifierConfig{Issuer: issuer, Apps: apps, GatewaySecrets: []string{identitySecret}})
if err != nil {
	return err
}
exchange, err := dovenats.NewExchange(dovenats.ExchangeConfig{Conn: nc, Prefix: pier.DefaultRPCPrefix})
if err != nil {
	return err
}
calls, err := exchange.Answer("chat", "chat") // subject, queue group
if err != nil {
	return err
}
responder := dove.NewResponder(calls, func(ctx context.Context, req dove.Message) (dove.Message, error) {
	who, err := verifier.ReadIdentity(pass.MapCarrier(req.Headers))
	if err != nil {
		return dove.Message{}, errs.Wrap(err, "unknown caller", errs.Code.Attr("UNAUTHENTICATED"))
	}
	r, err := pier.ReadRequest(req.Headers)
	if err != nil {
		return dove.Message{}, errs.Wrap(err, "no command", errs.Code.Attr("INVALID_ARGUMENT"))
	}
	switch r.Method() {
	case 1: // SendMessage
		var msg chatv1.SendMessage
		if err := proto.Unmarshal(req.Payload, &msg); err != nil {
			return dove.Message{}, errs.New("bad message", errs.Code.Attr("INVALID_ARGUMENT"))
		}
		ack, err := chat.Send(ctx, who.AppID, who.UserID, &msg)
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

Backends push with [pier/sdk](sdk/go), a `moor.Router` over pier's route bucket and push prefix that it binds on first use; they need no node IDs, which the routes name.

pier keys every connection by **app and user**: moor's user is `<app>:<user>`, `pier.UserKey(who.AppID, who.UserID)`, such as `01J9ZQ4M3V6B7N8P9R0S1T2U3W:0193c1d2-…`. ward lets several apps share one pool of users, so the same user ID signs in to each of them; with the app in the key, a backend of one app reaches only that app's devices, a device signing in to one app does not replace its connection to another, and ward's webhooks for one app close only that app's connections. The SDK's `User(app, user)` builds such a target; a target of the bare user ID matches no connection, so nothing is delivered.

```go
nc, err := dovenats.Connect(dovenats.Connection{URL: natsURL}, dovenats.ConnectOptions{Name: "chat", Logger: logger, Retry: true})
if err != nil {
	return err
}
devices, err := piersdk.New(piersdk.Config{Conn: nc}) // PushPrefix: nats.push_prefix, RoutesBucket: routes.bucket
if err != nil {
	return err
}

// In a request handler, who is the sender, from ReadIdentity.
// A new message for bob's devices in this app, and for the sender's other
// devices in it, except the connection that sent it:
self := piersdk.User(who.AppID, who.UserID)
self.Except = who.SessionID
err = devices.Push(ctx, cmdNewMessage, body, piersdk.User(who.AppID, "bob"), self)
```

In the route bucket, moor's NATS locator keeps keys of letters, digits, `-` and `_` as they are and stores others, such as these with their `:`, as `=` and their base64url; backends never see that, as they pass and get the plain `<app>:<user>`.

`Push` looks up the routes, publishes one message to each node that holds a selected connection, and returns; delivery is at most once. Store every message first and number it per conversation, for example with [ordo](https://github.com/luminyra/ordo), so that clients fill gaps. `devices.Kick(ctx, pier.ReasonSessionEnded, "…", piersdk.User(app, user))` closes connections the same way.

`devices.Lookup(ctx, app, user)` returns the user's routes in that app, with `Platform`, `Session`, `Node` and `Background`: when `piersdk.Foreground(routes)` is false, send an offline push notification, for example through [bell](https://github.com/luminyra/bell). For presence, `devices.Locator(ctx)` gives moor's locator, whose `Watch` reports every change of every app: a route's `User` is the key, so split it with `pier.SplitUserKey` (app IDs hold no `:`) and skip other apps' routes. A backend that builds its own `moor.Router` over `moornats.OpenLocator` and `dovenats.NewDirect` with the same bucket and prefix works too; use `OpenLocator`, not `NewLocator`, which would reset the bucket's replicas to its own.

### Hearing from ward

pier closes connections when ward ends what they stand for, on every node, by the key `<appId>:<userId>` and only for apps in `auth.apps`:

| Event | pier closes |
| --- | --- |
| `session.ended` | The session's connections, with reason 500 and ward's reason in the text. |
| `user.deleted` | All of the user's connections to the app, with reason 501. |
| `user.updated` with `disabled: true` | All of the user's connections to the app, with reason 502. |
| `machine.deleted`, `machine.updated` with `disabled: true` | All connections of the machine, such as an agent, to the app, with the same reasons. |

An event never closes another app's connections. Apps that share a pool of users each hear of every change to its users, so a user deleted or disabled in the pool gets one event per app, and each closes that app's connections. Events may come twice; closing a closed session does nothing.

**A closed connection stays closed.** The access token of a session that ended is good until it expires, and would let the client straight back in. pier remembers what ward ended for `ward.token_ttl` and refuses such tokens with 401. For this each node reads the events over a consumer of its own, `<group>-ended-<node>`, which it makes anew at each start from as far back; one that is not used goes after an hour. NATS permissions have to let pier create, delete and read it. By webhook alone, only the node that the webhook reaches remembers, and until it restarts.

**From NATS** (recommended). With its `nats` setting, ward publishes every event to the JetStream stream `WARD_EVENTS`, on `ward.events.<app>.<type>`. Point ward at pier's NATS cluster, and pier's nodes consume the stream through one durable consumer that they share (`ward.events.group`), so one node acts on each event, from the moment the consumer is first created. pier starts without the stream and consumes it once ward has created it, also after the stream was deleted. An event that fails is redelivered until it is handled, up to five minutes apart. pier's NATS user needs to read the stream and create its consumer; `ward.events.disabled: true` turns this off.

**By webhook.** For a ward that does not publish to NATS, give pier a webhook listener, reachable from ward only, and create a webhook for it in each app, or one for every app, taking the `session.ended`, `user.*` and `machine.*` events:

```sh
curl -s "${admin[@]}" -d '{"url":"http://pier.chat.svc:8080/hooks/ward","eventTypes":["session.ended","user.*","machine.*"]}' "$base/v1/apps/${app}/webhooks"
# {"webhook":{...},"secret":"whsec_..."}
```

and put each app's secret in `ward.webhook.app_secrets` under its ID, or the secret of a webhook of every app in `ward.webhook.secrets`. pier verifies each webhook with [ward's SDK](https://github.com/luminyra/ward/tree/main/sdk/go) and answers 204, 401 to one ward did not sign, and 500 when a kick failed, which ward retries. ward gives an app up to 20 webhooks, so the app's backend has webhooks of its own; pier no longer passes them on.

## Operating

**Nodes.** Run several pier nodes behind an L4 load balancer, each with a unique `node`; on Kubernetes, `POD_NAME` from the downward API gives a StatefulSet's or Deployment's pod name. Clients reconnect to any node. Routes live in the JetStream bucket with a lease, so a node that dies leaves routes that lapse within `routes.ttl`.

**Drain.** On `SIGTERM` pier withdraws readiness, refuses new connections with reason 6, `reconnect`, and asks its clients to reconnect, at `drain.rate` connections per second or spread over 80% of the time left in `lifecycle.shutdown_timeout`, with `drain.hint` as the text. Set `shutdown_timeout`, and the platform's grace period, long enough to move every client without a thundering herd: at 1,000 connections per second, 100,000 connections take 100 seconds. Each connection removes its route as it ends.

Unsigned identity forwarding emits a warning on startup and each configuration reload. The admin status response reports the active `identity_signing` flag.

**Readiness.** `GET /readyz` on the admin address is 200 while the node takes connections and NATS is connected; `/livez` stays 200 while draining. `GET /status`, from loopback unless `admin.allow_remote`, shows the node, its connections and services.

**Deck on a standalone node.** Set `admin.console_app` to Deck’s Ward operator app and grant its readers the `pier.viewer` app role, or the role named by `admin.console_role`. The console uses Pier’s configured Ward issuer and keys. Its audience is checked separately from `auth.apps`. Keep the admin listener private and proxy only `GET /v1/admin/status` from Deck. Leave `admin.allow_remote` off to keep the original `/status` loopback-only. Changes to the admin configuration require a restart.

The authenticated endpoint describes the node that answered. It returns the existing status fields (`node`, `version`, `identity_signing`, `connections`, `pending`, `admission` and `services`) plus `live`, `ready` and `nats_connected`. The service strings list each configured route’s ID, name and NATS subject. A running node continues to answer HTTP 200 when NATS disconnects, with `ready` and `nats_connected` false. The endpoint has no control operations. It is absent without `admin.console_app`. Invalid tokens receive 401, callers without the required access receive 403, and a verifier unable to obtain Ward’s keys returns 503.

**Scaling.** One node holds hundreds of thousands of idle connections (moor measures about 10 KB each); requests cost one NATS round trip. Scale backends independently: each is a queue group.

**Metrics** (Prometheus on `/metrics`, or OTLP), none labeled by user, app or session:

| Metric | Labels | Meaning |
| --- | --- | --- |
| `moor_connections` | `moor_transport`, `moor_platform` | Admitted connections; `moor_platform` is `ios`, `android`, `macos`, `windows`, `web`, `linux`, `other` or `unknown`. |
| `moor_connections_pending` | | Connections still authenticating. |
| `moor_connection_duration_seconds` | `moor_transport`, `moor_close_reason` | How long connections lasted, by why they ended. |
| `moor_connection_events_total` | `moor_event`, `moor_close_reason`, `moor_transport` | `connected`, `disconnected`, `refused`, `overflow` and `refresh-failed`. |
| `moor_messages_dropped_total` | | Pushes this node's inbox dropped because it fell behind. |
| `pier_request_duration_seconds` | `service`, `code` | Every request, `code` being `OK`, a pier code or the backend's; past 64 distinct backend codes, or for one longer than 64 bytes, `OTHER`. |
| `pier_connections_refused_total` | `reason` | Connections refused by `connections.max_*`: `total`, `source` or `user`, `waited_longest` for one that lost its place to another while it signed in, or `unknown_source` for a gateway's that does not say where it comes from. |
| `pier_kicks_total` | `event` | Kicks that ward's events caused, by event type, from NATS or by webhook. |
| `pier_webhooks_total` | `status` | Webhooks received and the status answered. |
| `go_*` | | Go runtime memory, allocations, goroutines, GC goal and limits, as the OpenTelemetry conventions name them. |

The connection metrics come from [otelmoor](https://github.com/luminyra/obs/tree/main/otelmoor), so every moor-based service reports them under the same names.

**Traces.** Each forwarded request gets a client span, `request <subject>`, from `oteldove.Requester`, and its trace context travels in the request headers; `oteldove.ResponderMiddleware` on the responder continues it as a server span. Each of ward's events from NATS gets a consumer span that continues ward's trace.

**Logs.** JSON by default; with `telemetry.otlp_logs` and an endpoint, each record also goes to the collector, linked to its trace. At `debug`, pier logs each connection and disconnection with the user, as `<app>:<user>`, device, session and reason, and each failed request; unavailable backends and timeouts are logged at `warn`.

## Development

pier needs Go 1.27 and builds against the other Luminyra modules through the workspace's `go.work`, which the Makefile finds by itself; a standalone checkout uses the released versions in `go.mod`. The repository holds three modules: pier itself, [`api`](api), the contract with backends, released with `api/vX.Y.Z` tags, and [`sdk`](sdk/go), the Go SDK of backends, released with `sdk/vX.Y.Z` tags.

```sh
make check   # Formatting, module, vet and go fix checks; race tests with at least 90% coverage
make lint    # golangci-lint with .golangci.yml in every module; needs golangci-lint v2, and is not part of check
make run     # Run pier with examples/pier.toml, or CONFIG=<file>
make build   # bin/pier
make image   # The pier:dev image, built from the workspace root
make help    # Every target
```

The tests run pier in process against an embedded NATS server with JetStream, with tokens signed by a test key served as a JWKS: they connect over TCP, TLS and WebSocket, forward requests to a responder that checks the signed identity with ward's SDK, map its errors, refresh tokens, set the background flag, push through a backend's `moor.Router`, keep two apps of one shared pool of users apart, close sessions and users by ward's events on NATS and by signed webhooks, wait for ward's stream, and drain. The examples are tested too.

## License

[MIT](LICENSE)
