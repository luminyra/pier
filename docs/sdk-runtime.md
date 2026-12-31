# Pier SDK runtime boundary

Pier is registered in the unified SDK Generator as a `custom` `binary-frame`
protocol. Its gateway forwards opaque application payloads and has no
versioned service or method registry from which a business SDK could be
generated safely.

The service-owned `scripts/generate-sdk.sh` entrypoint packages the runtime
sources already maintained by this repository for each requested target:

| Target | Packaged sources | Runtime boundary |
| --- | --- | --- |
| Go | `api/pier.go` | Wire/API contract, frame-related constants, request and error types |
| TypeScript | `sdk/typescript/src/*.ts` | WebSocket frame client, session, heartbeat, close and error types |
| Swift | `sdk/swift/Sources/LuminyraPier/*.swift` | WebSocket frame client, reconnecting connection, heartbeat, close and error types |
| Kotlin | `sdk/kotlin/src/{commonMain,javaMain,iosMain}/kotlin/dev/luminyra/pier/*.kt` | WebSocket frame client, reconnecting session, heartbeat, close and error types |

The generated output exposes generic byte-payload operations such as request,
notify, refresh, push delivery, and the Pier background control command. It
does not add typed business methods, infer command numbers, or create payload
models. Applications own those definitions because Pier deliberately does not
inspect their payloads.

The manifest lists both TCP and WebSocket as Pier server transports. The
existing language client sources contain WebSocket adapters only. The
generator does not claim to provide a TCP client adapter until one is added to
the corresponding runtime source tree.

## Invocation

The unified executor invokes the script once per target and passes an isolated
staging directory in `SDK_OUTPUT_DIR` and the target name in `SDK_TARGET`:

```sh
SDK_OUTPUT_DIR=/tmp/pier-sdk-stage SDK_TARGET=typescript \
  sh scripts/generate-sdk.sh
```

The script clears only the selected target directory before copying files. It
never downloads a tool, edits the source clients, or publishes a package.
