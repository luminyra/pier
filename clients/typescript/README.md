# @luminyra/pier

Authenticated binary WebSocket requests, notifications, pushes, heartbeat, token rotation and reconnection.
Browser ES modules with TypeScript declarations and no runtime dependencies.

## Install from source

With Node 22 or later, run `npm ci`, `npm test` and `npm pack` in
`clients/typescript`. In your application install the resulting archive.

```sh
npm install /path/to/luminyra-pier-0.1.0.tgz
```

## Usage

```ts
import { PierSession } from '@luminyra/pier'

const session = new PierSession({
  url: 'wss://gateway.example.test/ws',
  token: async (fresh, signal) => {
    const tokens = await getUserTokens({ fresh, signal })
    return { accessToken: tokens.accessToken, expiresAt: Date.parse(tokens.accessTokenExpireTime) }
  },
  onPush: ({ command, payload }) => handlePush(command, payload),
  onConnected: client => restoreState(client),
  onDisconnect: reason => handleClose(reason),
  onError: error => handleError(error),
})
session.start()
// In an event handler, while connected:
const client = session.current
if (client) await client.request(command, payload)
// On sign-out or disposal:
session.close()
```

Supply only short-lived user access tokens, never service keys. The client
uses an Auth frame over WSS. Use WS only on localhost. Return a fresh token
for the same user, device and session whenever `fresh` is true. Expiry is
Unix milliseconds or null for no expiry. Automatic renewal starts up to
a minute early. An identity change stops the session.

`start()` starts asynchronously. Call `await session.setBackground(document.hidden)`
initially and on visibility changes. The session restores this state after a
reconnect. Use `onConnected` to fetch missed pushes.
`current` is undefined while offline. Reconnects use jittered backoff up to
30 seconds when `PierClosed.shouldReconnect` permits it. Pending operations
fail on disconnect and are never replayed. Check `needsSignIn` on terminal
disconnects. A token provider failure at connection time stops the session
and calls `onError`. Call `start()` again after recovering.

Use `token: wardSession.token` to share a signed-in Ward session. Multiple
features can share the socket via `const detach = session.subscribe({ onConnected,
onPush, onDisconnect })`. A late subscriber immediately sees a live connection.
Registrations survive reconnects. Call `detach()` when a feature is disposed.
Listener errors go to `onError`. Keep payloads read-only for other listeners.

For manual lifecycle management, `await PierClient.connect({ url, accessToken })`
opens one connection. Use `request(command, bytes)` or `notify(command, bytes)`
with service-specific Uint8Array payloads. Call `refresh(newToken)` before
expiry and `close()` on disposal. `PierError.code` identifies failed requests
and timeouts (15 seconds by default, configurable with `timeoutMs`).
