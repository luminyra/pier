# Changelog

All notable changes to `github.com/luminyra/pier/sdk` are documented in this file. The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this module adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- `admin.Client.AuditPage` reads further pages of the audit log, and releases and nodes have a `History`.

## [0.2.2] - 2026-12-22

Released as `sdk/v0.2.2`.

### Fixed

- Requires dove/nats v0.7.3: a connection opened with `nats.Connect` keeps reconnecting while the server refuses its credentials.

## [0.2.1] - 2026-12-21

Released as `sdk/v0.2.1`.

### Changed

- Dependencies are updated to their latest releases: dove/nats v0.7.2 fails a request with invalid header keys permanently instead of retrying it.

## [0.2.0] - 2026-12-20

Released as `sdk/v0.2.0`.

### Changed

- `Devices` opens pier's route bucket with moor/nats v0.3.0's `OpenLocator` instead of `NewLocator`: it no longer creates the bucket or updates it, which reset the replicas that pier's `routes.replicas` chose to one, and a backend's NATS user no longer needs permission to manage the bucket's stream. Until a pier node has created the bucket, calls fail and retry after `Retry` as before JetStream is up.
- One bind runs at a time, apart from the callers' contexts and within ten seconds. A caller whose context ends stops waiting without holding up or failing the others, and the first caller's cancellation is no longer cached for `Retry`.

## [0.1.0] - 2026-12-16

Released as `sdk/v0.1.0`.

### Added

- `Devices`, the Go SDK of pier for backends: `Push`, `Kick` and `Lookup` a user's connected devices over pier's NATS cluster, with `User(app, user)` targets keyed as pier keys them and `Foreground` to decide on offline notifications. It binds the moor router over pier's route bucket and node inboxes on first use and retries after `Retry`, so a backend may start before NATS or pier.
