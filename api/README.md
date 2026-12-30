# pier/api

The contract between [pier](https://github.com/luminyra/pier) and the services behind it on NATS, and the clients in front of it: how commands name services and methods, pier's default subjects and bucket, the headers of a forwarded request, the key of a user's connections, the error payload and pier's close reasons.

```sh
go get github.com/luminyra/pier/api
```

The package is named `pier` and imports nothing but the standard library:

```go
import pier "github.com/luminyra/pier/api"
```

| To | Use |
|---|---|
| Split a command into service and method, or build one | `Service`, `Method`, `Command`; `CommandSetBackground` is pier's own |
| Answer on pier's subjects and share its routes | `DefaultRPCPrefix` (`im.rpc`), `DefaultPushPrefix` (`im.push`), `DefaultRoutesBucket` (`moor_routes`) |
| Read what pier says of a forwarded request | `ReadRequest(headers)`: `Command`, `ID`, `Node`, `Transport`; the `Header*` names |
| Push to, kick or look up a user's devices | `UserKey(app, user)`, `"<app>:<user>"`, and `SplitUserKey` |
| Decode a failed Response | `ParseError`, the `Code*` constants |
| Tell why pier closed a connection | `ReasonSessionEnded` (500), `ReasonUserDeleted` (501), `ReasonUserDisabled` (502) |

## Who sent a request

The caller is not in the `Pier-*` headers. pier writes it in the `Identity-*` headers of [seal/pass](https://github.com/luminyra/seal/tree/main/pass): subject, app, session, device, platform, issuer, roles, organization and scopes of the caller's ward access token, signed with `Identity-Signature` when pier has `auth.identity.secret`. A Go backend reads them with [ward's SDK](https://github.com/luminyra/ward/tree/main/sdk/go), the same way it reads what [quay](https://github.com/luminyra/quay) signs over HTTP:

```go
verifier, err := ward.NewVerifier(ward.VerifierConfig{Issuer: issuer, Apps: apps, GatewaySecrets: []string{secret}})
who, err := verifier.ReadIdentity(pass.MapCarrier(msg.Headers)) // who.AppID, who.UserID, who.SessionID, who.DeviceID...
req, err := pier.ReadRequest(msg.Headers)
target := moor.Target{User: pier.UserKey(who.AppID, who.UserID)}
```

Without the secret, pier writes the headers unsigned; read them with `pass.Read` only where NATS accounts or permissions ensure that nothing but pier publishes on `<rpc_prefix>.>`.

## Versioning

Released with tags `api/vX.Y.Z` in the pier repository. pier and its backends may upgrade apart within a minor version.
