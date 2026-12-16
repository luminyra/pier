# Changelog

All notable changes to `github.com/luminyra/pier/sdk` are documented in this file. The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this module adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0] - 2026-12-16

Released as `sdk/v0.1.0`.

### Added

- `Devices`, the Go SDK of pier for backends: `Push`, `Kick` and `Lookup` a user's connected devices over pier's NATS cluster, with `User(app, user)` targets keyed as pier keys them and `Foreground` to decide on offline notifications. It binds the moor router over pier's route bucket and node inboxes on first use and retries after `Retry`, so a backend may start before NATS or pier.
