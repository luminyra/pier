# pier/sdk

The Go SDK of [pier](https://github.com/luminyra/pier) for backends: push frames to a user's connected devices, close their connections and look them up, over the NATS cluster that pier's nodes share, whichever node holds them.

```sh
go get github.com/luminyra/pier/sdk
```

The package is named `pier`; the contract, with the commands, the defaults and `UserKey`, is [`pier/api`](../api):

```go
import (
	pierapi "github.com/luminyra/pier/api"
	pier "github.com/luminyra/pier/sdk"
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
