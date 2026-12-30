# pier/sdk

The Go SDK of [pier](https://github.com/luminyra/pier) for backends: push frames to a user's connected devices, close their connections and look them up, over the NATS cluster that pier's nodes share, whichever node holds them.

```sh
go get github.com/luminyra/pier/sdk/go
```

The package is named `pier`; the contract, with the commands, the defaults and `UserKey`, is [`pier/api`](../api):

```go
import (
	pierapi "github.com/luminyra/pier/api"
	pier "github.com/luminyra/pier/sdk/go"
)

nc, err := dovenats.Connect(dovenats.Connection{URL: natsURL}, dovenats.ConnectOptions{Name: "orders", Logger: logger, Retry: true})
devices, err := pier.New(pier.Config{Conn: nc}) // PushPrefix, RoutesBucket: pier's, when not the defaults

err = devices.Push(ctx, pierapi.Command(20, 1), body, pier.User("shop", "ada"))
routes, err := devices.Lookup(ctx, "shop", "ada")
if !pier.Foreground(routes) {
	// nobody is looking: notify through bell or beam as well
}
err = devices.Kick(ctx, pierapi.ReasonSessionEnded, "signed out", pier.User("shop", "ada"))
```

| To | Use |
|---|---|
| Reach every connection of a user in an app | `User(app, user)`, a `moor.Target`; set `Device`, `Session`, `Platforms` or `Except` on it to narrow it |
| Push a frame | `Push(ctx, command, payload, targets...)`: at most once, handed to NATS when it returns |
| Close connections | `Kick(ctx, reason, text, targets...)`, with pier's `Reason*` |
| See where a user is connected | `Lookup(ctx, app, user)`, and `Foreground(routes)` |
| Watch presence, or deliver to routes already looked up | `Locator(ctx)` and `Router(ctx)` |

`New` does not touch NATS. The first call binds a `moor.Router` over pier's route bucket and node inboxes; when that fails, such as before JetStream is up or before a pier node has created the bucket, calls return the failure for `Config.Retry` (five seconds) and then try again, so a backend may start before NATS or pier does. One bind runs at a time, apart from the callers' contexts and within ten seconds: a caller whose context ends stops waiting without failing the others.

The SDK opens the bucket with `moornats.OpenLocator` and never creates or updates it, so it keeps the replicas and marker TTL that pier's `routes` settings chose, and a backend's NATS user needs only to read the bucket's stream info and keys and publish to the node inboxes, not to manage the stream.

## Operator API

Import [sdk/admin](admin) in a trusted Go backend. Point it at the private
management origin of a node or of `pier control`. A standalone node only
exposes `Status` when `admin.console_app` is set. Pass a raw Ward user JWT
issued for that app on **each** call. The server checks the caller's roles.
Keep the listener and credentials private.

```go
import (
    "context"
    "github.com/luminyra/pier/sdk/go/admin"
)

func snapshot(ctx context.Context, token string) (admin.Status, error) {
    c, err := admin.New("https://pier-control.example.org")
    if err != nil {
        return admin.Status{}, err
    }
    return c.Status(ctx, token)
}
```

Share a client across requests. `New` uses a 25-second timeout. For private
CAs or custom deadlines use `NewWithClient(origin, h)` with a trusted transport
that does not retry writes. Both constructors accept HTTPS or loopback HTTP,
disable cookies and redirects, and always use `/v1/admin/`.

| Method | Required role by default | Behavior |
|---|---|---|
| `Status(ctx, token)` | `pier.viewer` on a node, viewer or operator on control | Check `Ready` and `NATSConnected` even on HTTP 200. `Control` identifies the aggregate view and `CanWrite` reflects the caller's role. |
| `Cluster(ctx, token)` | Viewer or operator on control | Read nodes and releases, newest first. |
| `Audit(ctx, token)` | `pier.operator` on control | Inspect attempts and outcomes, newest first. |
| `Devices(ctx, token, node, offset)` | Operator on control | Start at zero. Advance by the number of devices returned until the page is empty or the offset reaches `Total`. |
| `Publish(ctx, token, base, policy)` | Operator on control | Send a complete policy using `cluster.Releases[0].Revision` as the expected base. Returns the new revision. |
| `Rollback(ctx, token, base, revision)` | Operator on control | Republish an older retained revision as a new one. |
| `Drain(ctx, token, node, draining)` | Operator on control | Pass false to resume. Check `AppliedDrain` in a later snapshot. |
| `Kick(ctx, token, node, device)` | Operator on control | Use a device returned by `Devices` for that node. Its connection reference protects a newer session from a stale command. |

Use `errors.As` with `*admin.Error` to inspect the HTTP status and request ID.
A 403 indicates missing access. On 409 refresh the cluster or device list
and reconsider the command. A timeout, disconnect, invalid acknowledgement
or 503 can leave a write's outcome unknown. Check audit events and the latest
state before deciding whether to issue another command. The SDK never
automatically repeats a command.
