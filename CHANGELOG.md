# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [sdk/typescript 0.1.1] - 2026-12-31

Released as `sdk/typescript/v0.1.1`.

### Added

- clients: The TypeScript client is on npm: `npm install @luminyra/pier`.

## [sdk/kotlin 0.2.0] - 2026-12-31

Released as `sdk/kotlin/v0.2.0`.

### Added

- clients: The Kotlin client is a Kotlin Multiplatform library for the JVM, Android and iOS.

### Changed

- clients: **Breaking** in Kotlin: `httpClient` is a Ktor `HttpClient` instead of an `OkHttpClient`, `PierError` and `PierClosed` are `kotlinx.io.IOException`s (still `java.io.IOException` on the JVM and Android), `PierClient` is an `AutoCloseable` instead of a `java.io.Closeable`, and Android needs API 26.

## [0.14.0] - 2026-12-31

Released as `v0.14.0`.

### Dependencies

- Require `dove v0.7.0`, `pier/api v0.1.2`, `ward/sdk v0.15.0`.

### Added

- `pier control` keeps its audit log in the stream `<routes.bucket>_audit_log` for `admin.audit_retention`, 90 days by default and at most 64 MiB, instead of the last 64 events. `GET audit` takes `before` and `limit`, and still has the events from before. Its NATS user has to be allowed to make and read that stream; until then it keeps 64 events as before.
- Releases and nodes have a `history`, the time their releases bucket was made.

### Changed

- `pier gateway` holds its `node` name: a second process of the name does not start. A gateway that did not stop in good order, or runs an earlier version, holds the name for another 15 seconds. Its NATS user has to be allowed to read its own key in the `_nodes` bucket; until then the gateway logs an error and starts without the guard.

### Fixed

- Gateways take the release of a releases bucket that was made anew, which they ignored until a restart, and report an error when NATS keeps answering with older releases.
- The log of a reload counts the services in effect, and warns of `services` and `limits` that the published release decides otherwise.
- clients: A connection that went silent is noticed in every language. The client closes it, and reconnects, when neither the answer to its ping nor anything else arrives within the request timeout. It waited for the network to report the loss, which can take many minutes.
- clients: Kotlin refuses an enrollment key with a service prefix, such as `berth_enroll_`, as TypeScript and Swift do.

## [sdk 0.3.0, api 0.1.2] - 2026-12-31

Released as `sdk/v0.3.0`, `api/v0.1.2`.

### Added

- sdk: `sdk/admin` calls the management listener from a trusted backend: status, cluster, audit log, devices, publish, rollback, drain and kick.

### Changed

- api: `CodeTooLarge` is documented for a reply larger than `connections.max_frame_bytes`, and the reasons for deleted and disabled users for machines too.

## [0.13.0] - 2026-12-30

Released as `v0.13.0`.

### Added

- Manage gateway configuration and policy revisions from a control process. Inspect connected devices and disconnect an exact session across gateways.

## [0.12.2] - 2026-12-30

Released as `v0.12.2`.

### Changed

- Use common Consul environment handling and verified Ward user identities.

## [0.12.1, sdk 0.2.3] - 2026-12-29

Released as `v0.12.1`, `sdk/v0.2.3`.

### Dependencies

- [`pier`](https://github.com/luminyra/pier/compare/v0.12.0...v0.12.1) updates its Go module dependencies, including `obs/oteldove v0.4.0`, `resil v0.8.1`, `seal v0.11.0`, `veto v0.4.1`.
- [`sdk`](https://github.com/luminyra/pier/compare/sdk/v0.2.2...sdk/v0.2.3) updates its Go module dependencies, including `dove/nats v0.10.0`, `moor v0.4.2`, `moor/nats v0.3.1`.

## [0.12.0] - 2026-12-29

Released as `v0.12.0`.

- Expose read-only node status on an optional Ward-authorized console endpoint.

## [0.11.0] - 2026-12-27

Released as `v0.11.0`.

### Added

- Limits on how many connections there are: `connections.max_total` (10000), `max_waiting` (1000, of those not signed in), `max_waiting_per_source` (20) and `max_waiting_per_network` (60, of an IPv6 /56), `max_per_source` (200, of those signed in) and `max_per_network` (600), and `max_per_user` (10 devices). Those who wait without signing in keep nobody out, neither on the node nor behind their address: the one that waits longest makes room, and is told that the node is overloaded. A refused client is told to back off: 429 or 503 before the upgrade, close reason 7 after. `pier_connections_refused_total` counts them by reason, and `/status` has `admission`. See the README's Connection limits.
- A session that ward ended, and a user or machine that it disabled or deleted, no longer gets back in with the access token from before, for up to 15 minutes. Each node remembers them for `ward.token_ttl`, over a consumer of its own on ward's stream, `<ward.events.group>-ended-<node>`: NATS permissions that name pier's consumer have to allow `CONSUMER.CREATE`, `DELETE`, `INFO` and `MSG.NEXT` of this one too.
- `listen.trusted_proxies` names the gateways whose `Identity-Client-Ip` says where a connection comes from.

### Changed

- **Breaking:** the limits above are on by default. Behind a gateway, set `listen.trusted_proxies`, or all its clients count as one source; behind a load balancer that hides addresses, set the limits per source and network to 0.
- An answer of a backend beyond `connections.max_frame_bytes` fails with `PIER_TOO_LARGE`, over both transports. It ended a WebSocket connection without a word, and the client got the same again after it reconnected.
- pier is built with a ward SDK that knows the app in the subjects of ward's events, `ward.events.<app>.<type>`. The durable consumer and its filter, `ward.events.>`, are the same, and take a ward of before and after.

### Security

- An error about the configuration no longer quotes a value that is malformed or lacks its quotation marks, which may be a secret, and one about `nats.url` does not quote the address, which may hold a password.
- **Breaking:** `telemetry.otlp_endpoint` must be `host:port` or a gRPC target such as `dns:///collector:4317`; one with `http://`, `https://` or a password is refused at the start, without quoting it. A `nats.url` needs a scheme or a port, as in `nats://nats` or `nats:4222`: a password in its place was looked up as the name of a server, and the log told it.
- `pier check` finds a malformed `nats.url`, such as a host name alone, and so does the start, before it connects to anything. Until now only the attempt to connect did.

### Fixed

- A device that reconnects before its connection of before has ended goes on getting pushes (moor). They stopped until the route was refreshed, up to `routes.ttl` / 3.
- When ward deletes or disables a machine, pier closes its connections, as it does those of a user, with reason 501 or 502. A webhook of ward's for pier has to take the `machine.*` events too.

## [0.10.0] - 2026-12-23

Released as `v0.10.0`.

### Changed

- ward's events are consumed with dove/nats's `Subscriber`. A missing or deleted stream is logged as `fetch failed`, with `retry_in`, and a new subscription as `subscribed`, in place of pier's own messages; change log alerts that match those. The durable, its subject and where it starts are the same.
- A kick by ward's events that is still running at shutdown may take all of `lifecycle.shutdown_timeout`, in parallel with the drain of the connections, instead of 5 seconds before it.
- Violations of the configuration under `auth.jwks` and `tls` name the setting itself, such as `auth.jwks.ttl`. `auth.issuer` and `auth.jwks_url` refuse URLs with user information or over 2048 bytes. At most 100 violations are listed.

### Fixed

- An event of ward's whose data does not have the form of its type is dropped with a log entry instead of redelivered without end (ward/sdk).

## [0.9.4] - 2026-12-22

Released as `v0.9.4`.

### Fixed

- An event of ward's that cannot be handled, as while the registry is unreachable, is redelivered until it is, up to five minutes apart. It was dropped after 5 deliveries, so an outage could leave a disabled user connected.
- pier subscribes again when ward's stream or its consumer is deleted, instead of ending the process.

## [0.9.3] - 2026-12-22

Released as `v0.9.3`.

### Security

- Requires seal v0.9.2, which keeps service tokens on the origin they were sent to when a redirect leaves it.

### Changed

- The `http.server.*` metrics no longer carry `server.address` and `server.port`, which came from the client's `Host` header: update dashboards and alert rules that use them (obs/telemetry v0.9.0).

### Fixed

- A NATS connection survives refused credentials, such as during a rotation, instead of closing for good. Consumers whose durable or stream was deleted stop with an error, which ends pier so that it subscribes again on restart, instead of idling unnoticed (dove/nats v0.7.3).

## [0.9.2] - 2026-12-21

Released as `v0.9.2`.

### Changed

- Dependencies are updated to their latest releases. The NATS metrics of ward's event consumer now carry `messaging.destination.template` (obs/oteldove v0.3.0) instead of `messaging.destination.name`; update dashboards and alerts that filter on the old attribute.

### Fixed

- Consul configuration: at least one second passes between blocking queries, and a key over 1 MiB is rejected (conf/consul v0.5.2).
- Access tokens: a JWKS fetch that runs out of the caller's time reports the keys as unavailable, and a duplicate `kid` sets aside only that key (seal v0.9.1).
- ward webhooks: an empty or too short secret is rejected instead of verifying (hail v0.9.1 through ward/sdk v0.8.1).
- NATS: messages with invalid header keys fail permanently instead of retrying (dove/nats v0.7.2); the route locator binds read-only where it only reads (moor/nats v0.3.0).
- A service component starts at most once (srv v0.8.2).
- TLS certificates are re-read at once when their files change (mint v0.2.1).

## [sdk 0.2.1] - 2026-12-21

Released as `sdk/v0.2.1`; see [sdk/CHANGELOG.md](sdk/CHANGELOG.md).

## [0.9.1] - 2026-12-20

Released as `v0.9.1`.

### Fixed

- A configuration reload applies whole or not at all: when the gateway refuses it, such as for an unreadable identity secret, the webhook secrets no longer switch anyway.
- The `Authorization` scheme `Bearer` of a WebSocket upgrade is case-insensitive.
- `pier_request_duration_seconds` labels at most 64 distinct backend codes, each up to 64 bytes; others count as `OTHER`, which bounds the series a backend can create.
- A failure to create a metric instrument is logged instead of dropped.
- The webhook handler's response writer supports `http.ResponseController`.

## [sdk 0.2.0] - 2026-12-20

Released as `sdk/v0.2.0`; see [sdk/CHANGELOG.md](sdk/CHANGELOG.md).

## [sdk 0.1.1] - 2026-12-19

Released as `sdk/v0.1.1`.

### Changed

- sdk requires the latest luminyra releases, moor v0.4.1 among them.

## [0.9.0] - 2026-12-18

Released as `v0.9.0`.

### Changed

- On startup, srv v0.8.1 validates `[lifecycle]` (`LIFECYCLE_*`): when `drain_delay` plus `withdraw_timeout` is not less than `shutdown_timeout` (30s by default), pier exits with a usage error instead of starting with a shutdown that cannot fit its budget. With `[discovery]` announcing and no `withdraw_timeout`, the announce timeout, or 5s, counts as `withdraw_timeout`.
- `pier version`, and the version pier reports, come from `srv.Version`: a binary built without a module version reports its VCS revision, with `+dirty` for a modified working tree, instead of `devel`.
- A panic in a lifecycle component, a dependency check or an ioc service is logged as `conc: task panicked: <value>` with its stack instead of `panic: <value>` (srv v0.8.1, ioc v0.3.1, conc v0.5.0).
- Built against the latest Luminyra libraries: disc v0.5.1, disc/consul v0.5.1 and conf/consul v0.5.1 release their retry timers as soon as they stop. Requires srv v0.8.1, ioc v0.3.1, hail v0.8.0, resil v0.7.0, trans/rpc v0.7.0 and trans/ws v0.5.1; trans stays at v0.6.0 (with trans/rest v0.5.0 and trans/proto v0.3.3) until hail is released for trans v0.7.0.
- sdk: requires resil v0.7.0, conc v0.5.0 and trans/ws v0.5.1.

## [0.8.1] - 2026-12-18

Released as `v0.8.1`.

### Changed

- Built against the latest Luminyra libraries: moor v0.4.1 removes the routes of connections that `Close` ends, and veto v0.3.2 and codec v0.5.1 carry their fixes.

## [0.8.0] - 2026-12-16

Released as `v0.8.0`.

### Added

- `[identity]`: the client listeners serve mutual TLS with pier's seal/workload identity, in place of `tls`, for a gateway in front of pier, and pier reads ward's keys with it. Requires seal v0.8.0.

## [0.7.0] - 2026-12-16

Released as `v0.7.0`.

### Added

- `[discovery]` registers pier's WebSocket address in Consul while it is ready and withdraws it before pier drains; requires disc consul/v0.5.0.

## [0.6.0] - 2026-12-16

Released as `v0.6.0`.

- **Breaking:** the configuration file, and the Consul key, are TOML. `examples/pier.yaml` is now `examples/pier.toml` and the image runs `-config /etc/pier/pier.toml`. Sections become tables such as `[auth]`, and each service is a `[[services]]` table. Environment variables and flags are unchanged.
- Requires ward/sdk v0.6.0, seal v0.7.0, conf v0.5.0, mint v0.2.0, sl v0.7.0, srv v0.7.0, dove/nats v0.7.0 and obs/telemetry v0.7.0.

## [0.5.1] - 2026-12-15

Released as `v0.5.1`.

- NATS is opened with dove/nats `Connect`, which also logs reconnections as before; requires ward sdk v0.5.0, hail v0.7.0 and seal v0.6.0.

## [0.5.0] - 2026-12-15

Released as `v0.5.0`.

- Disable WebSocket query credentials by default. Move browser clients to an Auth frame or explicitly set auth.query_parameter to access_token before upgrading. Unsigned identity forwarding is reported in logs and admin status.

## [0.4.2] - 2026-12-15

### Fixed

- Applying a configuration refuses a service ID outside 1 to 65535 instead of truncating it to 16 bits, where it would have named another service. Validation already refused such IDs, so a loaded configuration is unaffected.

### Changed

- The examples pass a context to their HTTP requests and dials and check write and close errors. `make lint` runs golangci-lint with the new `.golangci.yml` in both modules; it is not part of `make check`.

### Dependencies

- Requires pier `api` v0.1.1.

## [api 0.1.1] - 2026-12-15

### Changed

- `Method` masks the low 16 bits of a command explicitly; its results are unchanged.

## [0.4.1] - 2026-12-15

### Changed

- `auth.jwks_url` is passed to ward's SDK (`VerifierConfig.JWKSURL`, sdk v0.4.2) instead of being reached by rewriting requests in the key-set client, which now keeps seal's defaults, its timeout included.

### Dependencies

- Requires ward `sdk` v0.4.2.

## [0.4.0] - 2026-12-15

### Changed

- **Breaking for backends:** forwarded requests carry the caller in [seal/pass](https://github.com/luminyra/seal/tree/main/pass)'s `Identity-*` headers (`Identity-Subject`, `Identity-App`, `Identity-Session`, `Identity-Device`, `Identity-Platform` and the token's roles, organization and scopes), the same ones quay signs over HTTP, in place of `Pier-User`, `Pier-App`, `Pier-Session`, `Pier-Device` and `Pier-Platform`. With the new `auth.identity.secret` or `secret_file` (base64 of at least 32 bytes) pier signs them, and backends check them with ward's SDK, `Verifier.ReadIdentity`, given the same value in `gateway_secrets`. `Pier-Command`, `Pier-Method`, `Pier-Request-Id`, `Pier-Node` and `Pier-Transport` stay.
- **Breaking:** tokens are checked by [ward's SDK](https://github.com/luminyra/ward/tree/main/sdk/go): only access tokens (`typ` `at+jwt`) of the issuer pass. `auth.audience` is `auth.apps`; `auth.algorithms` is gone, as the SDK accepts ward's; `auth.jwks_url` is optional, defaulting to `<issuer>/.well-known/jwks.json`, and `auth.issuer` must be ward's URL.
- **Breaking:** `webhook` moved to `ward.webhook`; its `secrets` take webhooks of every app and the new `app_secrets` (`{<app>: [whsec_…]}`) each app's own, whose events never reach another app's connections. Webhooks are verified by ward's SDK.
- **Breaking:** `webhook.forward_url` and `forward_timeout` are gone: pier no longer relays ward's webhooks to a backend. Give the backend a webhook of its own in ward, or consume ward's events from NATS.
- **Breaking for dashboards:** `pier_webhooks_total` lost its `event` label; `pier_kicks_total` counts kicks from NATS and webhooks alike.
- pier is wired with [ioc](https://github.com/luminyra/ioc): resources close in reverse order on shutdown.

### Added

- ward's events from NATS: pier's nodes share one durable consumer (`ward.events.group`, default `pier`) of ward's `WARD_EVENTS` stream (`ward.events.stream`, `ward.events.subject_prefix`), and close the connections of ended sessions and of deleted or disabled users, as webhooks did. pier starts without the stream and consumes it once ward has created it; `ward.events.disabled` turns this off.
- [`github.com/luminyra/pier/api`](api), which backends import for commands, headers, user keys, error codes and close reasons.

### Dependencies

- Requires ward `sdk` v0.4.1, pier `api` v0.1.0, seal v0.4.0, ioc v0.2.0 and srv v0.5.0.

## [api 0.1.0] - 2026-12-15

### Added

- `github.com/luminyra/pier/api` (`api/v0.1.0`), package `pier`, a module without dependencies that holds what pier and its backends share: `Service`, `Method` and `Command` of a 32-bit command and `CommandSetBackground`; `DefaultRPCPrefix`, `DefaultPushPrefix` and `DefaultRoutesBucket`; the `Pier-*` header names with `Request`, `Request.Write` and `ReadRequest`; `UserKey` and `SplitUserKey`; pier's error codes with `Error` and `ParseError`; and the close reasons `ReasonSessionEnded`, `ReasonUserDeleted` and `ReasonUserDisabled`.

## [0.3.0] - 2026-12-15

### Changed

- **Breaking for dashboards:** the connection metrics come from obs `otelmoor`, under the names every moor-based service shares: `pier_connections` is `moor_connections` (labels `moor_transport`, `moor_platform`), `pier_connections_pending` is `moor_connections_pending`, `pier_connection_events_total` is `moor_connection_events_total` (labels `moor_event`, `moor_close_reason`, `moor_transport`; it now also counts `connected` and `disconnected`), and `pier_push_dropped_total` is `moor_messages_dropped_total`.

### Added

- `moor_connection_duration_seconds`, how long connections lasted, by transport and close reason.
- Go runtime metrics (`go_memory_used_bytes`, `go_goroutine_count` and the rest of the OpenTelemetry conventions).
- `telemetry.otlp_logs` sends log records to the OTLP collector as well, linked to their traces.

### Dependencies

- Requires moor v0.3.0, obs `telemetry` v0.6.0 and `otelmoor` v0.1.0.

## [0.2.0] - 2026-12-15

### Changed

- **Breaking for backends:** connections and routes are keyed by app and user. moor's user is `<app>:<user>`, the token's accepted `aud` and its `sub`, so apps that share ward's pool of users no longer reach each other's devices: a push or kick for one app's user reaches only that app's connections, a device signing in to one app no longer replaces its connection to another, and routes are per app. Backends now push, kick and look up routes with `moor.Target{User: app + ":" + user}` and `locator.Lookup(ctx, app+":"+user)`, from the `Pier-App` and `Pier-User` headers, which keep the plain app and user IDs.
- ward's webhooks close only the connections of the event's app, `<appId>:<userId>`; in a shared pool, ward's one `user.deleted` or `user.updated` per app closes each app's connections in turn.
- `auth.audience` refuses app IDs that contain `:`.

## [0.1.0] - 2026-12-15

### Added

- A long-connection gateway for instant messaging clients over TCP and WebSocket, optionally behind TLS, built on moor, configured by one strictly decoded YAML file, with `pier check` and `pier version`.
- Authentication with ward access tokens against its JWKS: the user, session, device, platform and app come from the token's claims; WebSocket clients may send the token in a header, a query parameter or an Auth frame; tokens refresh in band.
- Forwarding of client requests over NATS request and reply to the service that the command's high 16 bits name, with the payload untouched and the identity in `Pier-*` headers; one connection's requests in order; per-service timeouts; the backend's error codes and public messages, and pier's own, in a JSON error payload.
- Service 0, pier's own, with `SetBackground`, which records whether the app is in the background in the cluster's routes.
- Pushes from backends through a `moor.Router` sharing pier's route bucket and push prefix.
- ward's webhooks, verified as Standard Webhooks with several secrets: ended sessions and deleted or disabled users are closed on every node, and every webhook can be passed on to the app's backend.
- A rate limit per session, graceful drain at a bounded rate, a loopback admin listener with health, readiness, Prometheus metrics and status, traces of forwarded requests, and hot reload of services, limits and webhook secrets.
