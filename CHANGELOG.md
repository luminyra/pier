# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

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
