# The service API (`/v1/service`)

The API as OpenAPI: [service.yaml](openapi/service.yaml) and [instream.yaml](openapi/instream.yaml). A body with a field this API does not list is ignored (plugins are deployed at different versions); the fields it does list are still validated.

This is what a program sees when Warren runs it as a **service**: a Program
with a committed Service. It is HTTP/1.1 on a unix socket, plus raw byte streams.
You can use it from any language. A Go client is described at the end.

For the big picture (nodes, links, `allow`), see
[architecture.md](architecture.md).

## Where things are

The supervisor sets `WARREN_PROGRAM_DIR` in the service's environment, for
example `/run/user/1000/warren/default/programs/chat`, and `WARREN_INSTANCE`,
the instance id (`i1`, `i2`, ...; a new instance during a replace gets its own
directory). In it:

| Path | Made by | What it is |
|---|---|---|
| `service.sock` | Warren | The service API below. Connect and send HTTP. |
| `$WARREN_INSTANCE/in.sock` | the service | Warren connects here to deliver an inbound `stream`. |
| `to/<service>@<node>.sock` | Warren | With `sockets.to: true`, one socket per target that matches `reach`. |
| `$WARREN_INSTANCE/secrets/<secret>/<value>` | Warren | The Program's `as: file` secrets (0600), see [secrets.md](secrets.md). |

### The state directory

A Program (not an ExternalProgram, and not Warren itself) also gets
`WARREN_PROGRAM_STATE_DIR`, for example
`~/.local/state/warren/default/programs/chat`: a directory that, unlike the
program directory under the runtime directory, survives reboots. Warren makes
it (mode 0700) when the Program is first added, committed or staged, and
checks it on every full pass. A wrong mode on a directory you own is
repaired; a symlink or a directory of another owner is left alone, the Program
is not started and its status says `state directory <path> is not private to
the user`. Warren writes nothing there afterwards, and sets no quota. A
supervisor that does not set the variable leaves the program without it: treat
that as "no persistent state".

Warren makes the directory: do not create it. If it is missing, you have no
persistent state (a program that makes it again leaves an orphan that a later
Program of that name inherits).

The directory goes only when this node commits a delete of the Program, and
then only after every instance that ran with it has ended. A Program added
again usually starts empty, but do not assume it: one added again before
Warren noticed the delete (both committed within one pass), after a crash or
restart that came between the delete and Warren noticing it, after a staged
Program was dropped before the node joined, or in place of an ExternalProgram
of that name, keeps what is there. A `warren node db rollback`, a self-update rollback or a dropped
stage deletes nothing, and the directory is not rolled back with the database:
a program must accept state that is newer than the database. `warren mesh leave`
and `warren node uninstall` remove it with the rest of the mesh's state.

A Service selects callers with `allow` and targets with `reach`. Each list
combines rules with OR. A rule is an address glob or a map whose set fields
must all match. An empty `allow` lets in the local operator. An empty
`reach` grants no outbound dials. A committed NodePolicy can narrow inbound
remote calls further. Omit its `inbound` field for the default open policy,
or use `inbound: []` to refuse all remote stream opens.

Errors are HTTP statuses with a JSON body and the code in `X-Warren-Error`:

```
HTTP/1.1 404 Not Found
Content-Type: application/json
X-Warren-Error: no-target

{"error":"no-target","detail":"no service echo on this node"}
```

All the codes are in [Errors](#errors).

Every request names its instance in `X-Warren-Instance` (the value of
`WARREN_INSTANCE`). Without it a request belongs to the only running
instance. A Program run by a supervisor that has registered no instance yet
gets `503 instance`, and an instance that is not running gets `409 instance`;
an ExternalProgram has the one instance `i1`. Presence is per instance.

## `GET /v1/service/self`

Who this service is.

```
GET /v1/service/self

200 {"name": "chat", "node": "laptop",
     "labels": {"app": "chat"}, "annotations": {},
     "protocols": ["chat/1"]}
```

`protocols` are the ones from the presence request if one is open, else the
ones the operator configured. `node` is this node's name in the mesh.

## `PUT /v1/service/presence`

Tell Warren that the service is up and ready for streams. It is a **held
request**: the response headers come back at once, and the body stays open.
The service is up while the connection stays open. When it closes (or the
program dies), the service is down.

```
PUT /v1/service/presence
Content-Type: application/json

{"protocols": ["chat/1", "chat/2"]}

200 (headers at once, body held open)
```

- The body is optional. `protocols` replaces the configured ones in the
  directory; leave it out to keep them. At most 32 protocols.
- A second presence request of the same instance replaces the first. The
  first one ends with a last line `{"ended":"replaced"}`. When Warren removes
  the service, the held request ends with `{"ended":"shutdown"}`.
- Only services with inbound `stream` use presence. A `raw` service is up while
  the supervisor says its process runs.

If Warren restarts, the connection breaks. Open the presence again.

## `GET /v1/service/query`

Find services in the whole directory: this node's and every directly
connected member's.

Parameters, all optional:

| Parameter | Meaning |
|---|---|
| `selector` | A label selector (below). |
| `address` | Service and node address glob. |
| `name` | Service name glob. |
| `labels` | Label selector over the service's labels. |
| `protocol` | A protocol the service offers. |
| `verified` | Boolean, relative to the querying Service's pinned uid. |
| `serviceName` | Match a full ServiceName uid held by the service's hosting node. |
| `operator` | Require a local operator caller. |
| `node` | `*` for any ordinary node, or a literal node or sub-node name. |
| `node.labels` | Label selector over node labels. Locally assigned peer labels override matching self-set labels. |
| `node.keys`, `node.names` | Comma-separated full keys or name globs, respectively. Collided names match no node. |
| `node.endorsed`, `node.by` | Claim and, for labels, endorser. Use `self`, a full key, or `rule:<name>` for a named accept rule in NodePolicy. |
| `node.platform` | Platform glob such as `linux/*`. |
| `watch` | `1` or `true`: hold until the directory changes. |
| `since` | The `version` from an earlier answer. Used with `watch`. |

```
GET /v1/service/query?selector=app%3Dchat&node=server

200 {"version": "12",
     "services": [
       {"address": "chat@server", "name": "chat", "node": "server",
        "labels": {"app": "chat"}, "annotations": {},
        "protocols": ["chat/1"], "up": true}
     ]}
```

Entries are sorted by `address`. A service that is down is still listed, with
`"up": false`.

**Watching.** Send `watch=1&since=<version>`. If the directory has already
changed since that version, the answer comes at once. Otherwise Warren holds the
request until it changes, or for 60 seconds, then answers (maybe with the same
version). Without `since`, the answer is always immediate. A watching client
loops: answer, remember `version`, ask again with `since`.

`version` is a counter, as a string. It changes whenever the directory might
have changed. Treat it as opaque.

### Selectors

Selectors are Kubernetes-style, with requirements joined by commas (all must
hold):

| Form | Matches |
|---|---|
| `app=chat` or `app==chat` | label `app` is `chat` |
| `app!=chat` | `app` is not `chat`, or there is no `app` |
| `app in (chat,mail)` | `app` is one of the values |
| `app notin (chat,mail)` | `app` is not one of them, or missing |
| `app` | the label `app` exists |
| `!app` | the label `app` does not exist |

Keys and values use letters, digits, `-`, `_`, `.` and `/`. Omitting filters lists the whole directory. A bad selector gets `400 bad-request`.

## `POST /v1/service/streams`

Open a stream to another service. The request has no body and carries its
parameters in headers. It upgrades to a raw byte pipe.

```
POST /v1/service/streams HTTP/1.1
Host: warren
Connection: Upgrade
Upgrade: warren-stream
X-Warren-To: chat@server
X-Warren-Protocol: chat/1
```

| Header | Meaning |
|---|---|
| `X-Warren-To` | The target, `service@node`. A trailing `[route]` is accepted and ignored. |
| `X-Warren-Protocol` | Optional. Which protocol to speak. Default: the target's first one. |

On success:

```
HTTP/1.1 101 Switching Protocols
Connection: Upgrade
Upgrade: warren-stream
```

From here the connection carries raw bytes in both directions, between you and
the target's `in.sock` handler. When you stop writing, shut down the write
side (a half close); the target sees end-of-file and can still answer. The
stream is over when both directions have ended. Read the `101` with a proper
HTTP response parser on the raw connection, so that bytes after it are not lost.

### How long a stream lives

Warren never cuts a stream for being idle: no timer on its path (your socket,
Warren, the link channel, the target's socket) counts quiet time, so a stream
that carries nothing for hours stays open.

A stream ends when either side closes it, when the member loses its
membership or the grant that allowed the stream ends, or when Warren decides
the link to the other node is dead. Warren probes each peer session after
2 seconds of silence and declares the peer dead if the probe is not answered
within 4 more, so a node that was killed or cut off the network is noticed in
about 6 seconds. A node that closes its session on purpose is not dead: its
streams stay. When the peer is declared dead, every stream to or from that
node over the same link is reset: the socket you hold is shut down, so a read
sees end of file and a write fails with a broken pipe, the same as when the far
side closes it. Treat an end you did not ask for as a lost stream and open it
again. (If the far Warren was killed, its kernel may close the channel first,
with the same effect.) A stream to a node that had no session up when the
stream opened gets the signal if a session comes up later and is lost.

That is all Warren promises. It adds no keepalive of its own inside a stream,
and a service that wants to know sooner than the link does, or that the other
service (not just its node) is alive, should ping over the stream itself, for
example HTTP/2 PING with `ReadIdleTimeout` and `PingTimeout` on
`http2.Transport`.

Each open of a stream takes a channel of its own to the other node: a new
link connection and a new mutual TLS handshake, then one request and answer,
then the dial of the target's socket. That is a few round trips (about three
on a TCP link; see the measurements in
[architecture.md](architecture.md#stream-liveness-and-cost)), so a stream
that is wanted all the time is better opened once and kept than opened per
request. A stream does not share the peer session's connection.

On failure, you get an error status and the usual JSON body instead of `101`
(see [Errors](#errors)). Warren waits up to 30 seconds for the stream to open.

The caller's `reach` must match the target. For a remote open, the callee
then applies NodePolicy `inbound` and the target's `allow`. Warren checks
the protocol and readiness before delivery. A `protocol` rule in `allow`
or `inbound` matches the negotiated stream protocol. In `reach` and queries,
it matches the target's advertised protocols.

### The `to/` sockets

A Service with `sockets.to: true` also gets a socket for each target its
`reach` list matches in `<WARREN_PROGRAM_DIR>/to/` named
`<service>@<node>.sock`. Connecting to it opens a stream to that target. There
is no request and no response: bytes you write are the stream. If the stream
cannot be opened, the connection is closed with no explanation. The protocol
is the target's first one.

```
$ ls $WARREN_PROGRAM_DIR/to
chat@server.sock  chat@pi.sock
$ echo hi | socat - UNIX-CONNECT:$WARREN_PROGRAM_DIR/to/chat@server.sock
```

Warren adds and removes these sockets as the directory changes. A service
never gets a socket for itself.

The operator's sockets are under `<runtime>/<mesh>/admin/to/` and include
remote services. A local call uses `admin@<node>`. A remote call uses
`warren@<node>`, with the originating node's TLS key. It has the same inbound
and service policy checks as any other remote call. Every remote claim to
`admin` is refused.

`warren dial <address>` connects standard input and output to one of the
operator's sockets. The address is `service@node` or its [URL form](#the-url-form),
and the node may be a key:

```
$ echo hi | warren dial chat@server
$ echo hi | warren dial warren:chat@server
```

The end of the input is passed on as a half close, and the command ends when
the service ends the stream. Output to a pipe or a file is byte for byte. On a
terminal, what the terminal would act on is dropped. The socket gives no reason
when a stream cannot be opened: `warren dial` exits 1 when nothing came back and
it can tell that its input was not read, but otherwise a refused stream looks
like a service that said nothing.

## Inbound streams: `in.sock`

For a service with inbound `stream` (the default), the service listens on a
unix socket called `in.sock` in its instance directory (`$WARREN_PROGRAM_DIR/$WARREN_INSTANCE`, which Warren creates). It makes the socket
itself; Warren removes nothing there. For each stream, Warren connects and
sends one HTTP request:

```
POST /v1/stream HTTP/1.1
Host: warren
Content-Length: 0
Connection: Upgrade
Upgrade: warren-stream
X-Warren-From: chat@server
X-Warren-To: chat@laptop
X-Warren-Protocol: chat/1
```

| Header | Meaning |
|---|---|
| `X-Warren-From` | The caller address. It uses the callee's view of the member name, or the full key if the member has no unique name. |
| `X-Warren-Caller-Key` | The key of Warren on the caller's hosting node, authenticated by TLS for remote streams. |
| `X-Warren-Caller-Labels` | Optional JSON object of service labels asserted by the caller's hosting node. |
| `X-Warren-Verified` | Optional `name#<full uid>` when the callee pins that live ServiceName and both hosting nodes hold its claim. |
| `X-Warren-Stream` | A 16-digit hex stream id for log correlation. |
| `X-Warren-To` | The address that was reached (this service on this node). |
| `X-Warren-Protocol` | The protocol that was asked for, or the service's first. |

Warren builds these headers itself. Incoming headers cannot supply the
hosting key, labels, or verification result. A callee uses the full pinned
uid to verify a caller, so independent founders can use the same name.
The operator can apply a `ServiceName` with `spec: {}`, read its uid with
`warren get ServiceName <name>`, then run
`warren mesh endorse <node> ServiceName:<uid>` from a node holding the claim.
Append `revoke` to revoke the endorsement. The same command accepts
`label:<key>=<value>` claims.

The service answers:

- `101 Switching Protocols` with `Connection: Upgrade` and
  `Upgrade: warren-stream`. The connection is now the stream.
- or an error: any status of 400 or above with a JSON body
  `{"error": "...", "detail": "..."}`. Warren passes the status and code on to
  the caller. A status below 400 other than 101 counts as `502`.

Warren waits at most 10 seconds for the answer. If it cannot connect to
`in.sock` at all, the caller gets `502 offline`.

A service that does not start listening on `in.sock` is up (if it holds a
presence) but refuses every stream.

### Raw services

A service with inbound `raw` does not make `in.sock`. The operator gives a
`listen` path, and the program listens there. Warren connects and copies bytes
at once, with no HTTP request, so the program never learns the caller. Use
this for programs that know nothing about Warren: `socat`, a database, an SSH
daemon.

Warren resolves a raw service's `listen` path again when it delivers a stream
and then dials the resolved path. The short gap between that resolution and
the dial can only be exploited by a process of the same user, and a same-uid
process is fully trusted by design.

## Secrets

A Program's `secrets` entries ([secrets.md](secrets.md)) are on its
`service.sock` too. Neither call is ever logged by Warren, and both answer
with `Cache-Control: no-store`.

### `GET /v1/secrets/<name>`

The values of the entry `<name>` with `as: api`. Values are base64
(standard, padded), since they may be binary.

```
GET /v1/secrets/db

200 {"name": "db", "from": "ed25519:...", "epoch": "AAECAwQFBgcICQoLDA0ODw",
     "data": {"password": "aHVudGVyMg=="}}
```

`404 no-target`: the Program has no `as: api` entry of that name (entries
with `as: file` or `as: env` are not served here). `503 unavailable`: the
entry exists but nothing is delivered to this node (not selected, not sealed
to it yet, the creator not accepted, refused, or the seal does not open). An
epoch kept after the creator lost access is still served.

### `GET /v1/secrets`

Every entry of the Program with its state and epoch, without values: the
change indication of `onChange: notify`. A new `epoch` means new values.

```
GET /v1/secrets?watch=1&since=3

200 {"version": "4", "secrets": [
      {"name": "db", "from": "ed25519:...", "as": "api", "state": "delivered",
       "epoch": "AAECAwQFBgcICQoLDA0ODw"}]}
```

With `watch=1` and `since` the call holds until the list changes or 60
seconds pass. `state` is `delivered`, `kept`, `unavailable`, `refused` or
`undecryptable`.

## Children

A Child named `researcher` on `server` serves at
`<service>@researcher.server` and calls as `-@researcher.server`.
A runner mounts `<runtime>/<mesh>/children/researcher/` read-only and
binds its `serve/` directory read-write. The sandbox serves
`serve/<service>.sock`, using the same HTTP upgrade or raw byte protocol
as configured for that child service. Warren probes these sockets and
creates outbound `to/` sockets for the Child's `reach`. The sandbox needs
only its directory.

A child matches an address rule with a dot in its node pattern, such as
`*@*.server`. A `*@*` rule applies only to ordinary nodes. A rule combining
a child address with `node`, `labels`, `serviceName` or `verified` matches no
child. The hosting Warren asserts the child's identity over TLS.

Warren binds child directories to the Child uid. On Linux it uses checked
directory and socket handles. A symlinked service socket or a replaced
child directory fails closed. Deleting the Child closes its streams and
detaches the directory. Recreating the name allocates fresh directories,
including when a sandbox retains a mount of the old one. Child socket
routing is unavailable on platforms without the checked-handle operations.
A StoreAccess role can manage Child objects. [Store API](store-api.md#manage-children)

## Errors

| Status | Code | When |
|---|---|---|
| 400 | `bad-request` | a bad address, selector or body; a missing `Upgrade` header |
| 400 | `unsupported` | the target does not speak the protocol |
| 403 | `refused` | the target's `allow` list refuses this caller, or the remote node accepts no inbound opens (`listen: false`) |
| 403 | `unendorsed` | some rule in the target's `allow` list fails this caller only on a claim that can still arrive (`serviceName`, `verified` on a ServiceName-pinned service, `node.endorsed` for a `label:` or `ServiceName:` claim), or when the caller's own `reach` fails only on such a claim of the target. The same open can succeed once the endorsement reaches the node that checks the rule (the target's node for `allow`, the caller's own node for `reach`); `Redial` retries it slowly. A revoked claim answers `unendorsed` too, so `Redial` keeps retrying after a revocation. A mistyped `serviceName` uid, or a `by:` key that never endorses, also retries forever (backoff up to 30 s). A member caller can learn from it that some claim-gated rule matches its non-claim parts (not which claim) |
| 403 | `not-member` | the remote node does not know this node's key as a member |
| 404 | `no-target` | no such member, or no such service on that node |
| 404 | `unknown` | no such endpoint on `service.sock` |
| 409 | `instance` | `X-Warren-Instance` names no running instance |
| 429 | `busy` | too many open streams (see below) |
| 502 | `offline` | no route to the node (or it is not a member), the service is down, or its `in.sock` refuses |
| 503 | `instance` | the supervisor has not registered an instance yet |
| 503 | `not-available` | the remote node cannot read its policy right now |
| 503 | `unavailable` | `GET /v1/secrets/<name>`: nothing is delivered for that entry |
| 504 | `lost` | the stream failed on the way |

An error from the remote node, and a status of 400 or above from the target's
`in.sock`, is passed on unchanged.

Limits that give `429 busy`: 64 inbound and 64 outbound open streams per local
service, one pool of 64 for the local operator (`admin`), and 256 open streams
per remote member in each direction.

## The Go client

`github.com/warren-mesh/warren-mesh/sdk/go/client` wraps the calls above. It sends
`X-Warren-Instance` from `WARREN_INSTANCE` (`i1` when unset).

```go
c, err := client.New("")   // "" means $WARREN_PROGRAM_DIR
```

| Call | What it does |
|---|---|
| `c.Self(ctx) (Self, error)` | `GET /v1/service/self`. |
| `c.Present(ctx, protocols)` | Keeps the presence open until `ctx` ends, and opens it again if Warren restarts (retry after 100 ms, growing to a second). `protocols` may be nil. |
| `c.Find(ctx, Query{Selector, Name, Node, Protocol})` | One query. Returns `[]Service` and the version. |
| `c.Watch(ctx, query, func([]Service))` | Calls the function with the matches now and after every change, until `ctx` ends. |
| `c.Dial(ctx, "chat@server", "chat/1")` | Opens a stream. Returns a `net.Conn` that supports `CloseWrite`. An empty protocol means the target's first. |
| `c.DialURL(ctx, "warren:chat@server", "chat/1")` | `Dial` for the [URL form](#the-url-form). A bad URL is an error before anything is connected. |
| `c.Redial(ctx, address, protocol, func(net.Conn) error)` | Keeps one stream open: dials again whenever it ends. The first dial after a stream that held for 10 s is at once, then every 100 ms for 20 tries, then with a backoff up to 30 s. A Redial that has not yet held a stream starts with the backoff, from 200 ms. A `403 unendorsed` is retried too, with a floor of 5 s between tries; any other 403 ends it. A Warren restart cuts every stream and takes a second or less; see [updates.md](updates.md#what-a-restart-costs-a-stream). |
| `c.Listen(ctx, func(*Stream))` | Serves `in.sock`: answers `101` for every stream and calls the function in its own goroutine. `Stream` is a `net.Conn` with `From`, `To`, `Protocol`, `Labels`, `CallerKey`, `Verified` and `ID`. |
| `c.ListenFunc(ctx, accept, handle)` | `Listen` where `accept(from, protocol)` may refuse a stream with a status of 400 or above (code `refused`) before it is handed over. |
| `client.CloseWrite(conn)` | Half close, for a stream or any connection that supports it. A connection with no `CloseWrite`, or one whose `CloseWrite` reports `errors.ErrUnsupported`, is closed instead. Any other error is returned and the connection stays open. |
| `c.Secret(ctx, name) (Secret, error)` | `GET /v1/secrets/<name>`: `Data` holds the values as bytes; clear them when done. |
| `c.Secrets(ctx, since)` | `GET /v1/secrets`; with a `since` version it holds until the list changes. |

Refusals come back as `*client.Error`, with `Status`, `Code` and `Detail`.

A small echo service:

```go
func main() {
	ctx := context.Background()
	c, _ := client.New("")
	go c.Present(ctx, []string{"echo/1"})
	c.Listen(ctx, func(s *client.Stream) {
		defer s.Close()
		io.Copy(s, s)           // echo until the caller half closes
		client.CloseWrite(s)
	})
}
```

and a caller:

```go
conn, err := c.Dial(ctx, "echo@server", "echo/1")
conn.Write([]byte("hello"))
client.CloseWrite(conn)
b, _ := io.ReadAll(conn)
```

`Listen` accepts every stream Warren delivers; use `ListenFunc` to refuse
some by caller or protocol.

### The URL form

`warren:service@node` is one service address as one string, for a config file
that may also name something that is not on the mesh (a `unix:` path, say).
The node is a node name, a child or a key:

```
warren:browser@laptop
warren:browser@researcher.server
warren:browser@ed25519:zjDWVm0-zGKwbioRMbSobj04vN8DUMsq1vyj6LiQZyM
```

`warren://service@node` is accepted too and means the same. The bare form is
preferred: what follows the scheme is not a URL host, since a key has a colon
and generic URL parsers refuse it there. `a.URL()` writes the bare form.

It names exactly one thing to dial, and `selector.ParseURL` refuses the rest
with an error that says why:

| Refused | Why |
|---|---|
| no `warren:` prefix, or another case (`WARREN:`) | The scheme is lower case. |
| a third slash, or a port, slash or path after the node | An address is only `service@node`. |
| `*` and the service `-` | `*` is for rules, and `-` is a child caller. |
| `[link]` | Warren picks the route. The brackets have no effect on a dial. |
| `?`, `#`, `%`, whitespace | `?` is reserved. There is no fragment and nothing is percent encoded. |
| a padded or non canonical key, `_` or more than 24 bytes in a part of `<child>.<node>` | Warren does not take them as a target. |

The URL says where, not what is spoken, so the caller passes the protocol, as
with `Dial`. For `Redial`, parse the URL once and give it the plain address:

```go
a, err := selector.ParseURL("warren:chat@server") // sdk/go/selector
if err != nil {
	return err
}
return c.Redial(ctx, a.String(), "chat/1", use)
```

`a.URL()` writes the URL of an exact address again, in the bare form.

## Trying it with curl

On a node with a service called `echo` (any program, here `socat`):

```
D=$XDG_RUNTIME_DIR/warren/default/programs/echo
curl -s --unix-socket $D/service.sock http://warren/v1/service/self
curl -s --unix-socket $D/service.sock 'http://warren/v1/service/query?selector=app%3Ddemo'
```
