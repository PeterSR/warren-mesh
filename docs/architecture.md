# Warren architecture

This describes what the code does. Why it is built this way is in
[design.md](design.md).

The APIs are OpenAPI 3.1 documents in [openapi/](openapi/README.md),
one per API; the handlers validate payloads and the tests hold them to the
documents.

Warren is a mesh of personal machines with no server in it. Each machine runs
one `warren` process per mesh. It holds the machine's key and the mesh's
signed **objects**, opens encrypted channels to the other members, and runs
nothing itself. Everything else (networks, admission, supervision, updates,
services) is a separate **program** that Warren talks to over unix sockets.

## On one machine

```
warren-systemd                  the supervisor: started at login, starts Warren and the programs below
warren                          the node, one per mesh (Program "warren")
warren-link-tcp                 Program "tcp", filling the Link role "tcp"
warren-link-wireguard-netstack  Program "wireguard-netstack", filling the Link role "wireguard-netstack"
warren-tailscale                Program "tailscale", filling the Link and Admission roles "ts"
warren-update                   Program "update": a Service and a StoreAccess role
my-service                      Program "chat" with a Service "chat"
```

What runs is described by objects (next sections): a `Program` says how to
run a binary, a `Service` gives a Program an address in the mesh, and the
plugin roles `Link`, `Admission`, `Supervisor` and `StoreAccess` give a
Program an API socket. An `ExternalProgram` is a program Warren makes a
directory for but does not have started (for example a supervisor that did
not start Warren). Warren keeps the **desired set** of what should run; the
supervisor makes it true ([Supervision](#supervision)).

### Directories

Each user has three base directories. Every mesh has its own subdirectory in
the runtime and state directories; the lib directory is shared.

| Platform | Runtime | State | Lib |
|---|---|---|---|
| Linux and other unix | `$XDG_RUNTIME_DIR/warren`, else `/tmp/warren-<uid>` | `$XDG_STATE_HOME/warren`, else `~/.local/state/warren` | `~/.local/lib/warren` |
| macOS | `~/.warren/run` | `~/Library/Application Support/warren` | `~/Library/Application Support/warren/lib` |
| Windows | `%LOCALAPPDATA%\w\run` | `%LOCALAPPDATA%\w\state` | `%LOCALAPPDATA%\w\lib` |

`WARREN_RUNTIME_DIR`, `WARREN_STATE_DIR` and `WARREN_LIB_DIR` override them,
as do `--runtime-dir` and `--state-dir` on the command line. The runtime
directory of a mesh and the base directory above it are made with mode 0700,
and Warren, its supervisors and the `warren` command refuse to use them if
either is not private to the user (not owned by the user, open to group or
others, or a symbolic link): a `/tmp/warren-<uid>` fallback could have been
made by someone else, who could later swap the mesh's directory for their
own. Point `XDG_RUNTIME_DIR` or `WARREN_RUNTIME_DIR` at a directory of your
own if that happens; a `WARREN_RUNTIME_DIR` of your own must itself have
mode 0700. The lib directory is checked the same way, and a supervisor
socket served by another uid is refused; [install.md](install.md) lists
these refusals and their fixes.

### Sockets

Under `<runtime>/<mesh>/`:

```
control.sock                     the control API: operators and the warren command (0600)
supervisor.sock                  the supervisor API, served by Warren (0600)
lifecycle.sock                   health, logs, stop, rollback and upgrades, served by the supervisor (0600)
admin/to/<svc>@<node>.sock       the operator's outbound sockets
programs/<program>/
    service.sock                 Service: the service API
    link.sock                    Link role: the link API
    dial.sock                    Link role: served by the link plugin
    admission.sock               Admission role: the admission API
    store.sock                   StoreAccess role: the store API
    to/<svc>@<node>.sock         Service with sockets: {to: true}: outbound sockets
    i<n>/                        one directory per running instance
        in.sock                  the Service's instance listens here; Warren connects
        secrets/                 Secret values delivered as files
children/<child>/
    to/<svc>@<node>.sock         outbound sockets of a Child
    serve/<svc>.sock             served by a process in the Child's sandbox
```

`lifecycle.sock` is served by the supervisor, `dial.sock` by the link
plugin, `in.sock` by the program's instance and `serve/<svc>.sock` by the
sandbox; Warren serves or makes everything else. Warren's own Program is
`warren` and has the directory `programs/warren/i1/`.

Of Warren and the supervisor, only Warren writes or removes paths under `programs/` (`secrets/` included); a program's instance makes its own `in.sock` there. An instance directory
`i<n>/` goes when the supervisor reports that instance `ended` (its process
is gone and its stop completed), never because a report leaves it out; a
program's directory goes once its Program is deleted and no instance of it
is known. At start, the first status report also removes the instance
directories it does not list that nothing registered: what ended while
Warren was down. See
[supervisor-api.md](supervisor-api.md#instance-states-and-who-removes-what).

The supervisor gives every instance it starts three environment variables:
`WARREN_PROGRAM_DIR` (`<runtime>/<mesh>/programs/<program>`),
`WARREN_PROGRAM_STATE_DIR` (`<state>/programs/<program>`, which survives
reboots, see [service-api.md](service-api.md#the-state-directory)) and
`WARREN_INSTANCE` (`i<n>`). A program finds its sockets from the first and
the last.

### Names and path limits

| Name | Rule |
|---|---|
| node-scoped objects (Program, Service, Child, plugin roles, ...) | DNS label, at most 24 bytes |
| mesh-scoped objects (Distribution, Rollout, Secret, ServiceName) | DNS label, at most 63 bytes |
| NodePolicy, Node, Leave | always `node` |
| Endorsement | 32 lowercase base32 characters, computed from subject and claim |
| Status | `<prefix>.<name>[.<uid>]`, at most 128 bytes |
| local mesh name | DNS label, at most 16 bytes |

Reserved: the Program name `warren` (Warren's own), and the service names
`admin` (the local operator) and `warren` (a remote operator, see
[Operators and remote calls](#operators-and-remote-calls)), for Services and
for Child services alike.

Every socket Warren serves is made under a hidden temporary name and renamed
into place with its final mode, so a client that sees the path can connect
at once, and a replaced socket is never half made. Closing a listener
removes its path only while the path is still that listener's own socket.
Warren places `control.sock` before `supervisor.sock`: a supervisor's health
and ready checks go through the second, so the first exists by then.

A unix socket path is at most 107 bytes on Linux and 103 bytes on macOS and
other systems (Windows included). When Warren starts it checks that the
longest paths the layout can produce under the runtime directory fit: a
program name of the full 24 bytes with instance `i999999`, and a Child
service of the full length. Each program's own paths are checked again when
it is created. A `to/` socket whose path would be too long is skipped.

## The mesh

A **mesh** has an id: the uid of its genesis Endorsement, 32 lowercase base32
characters. On one machine a mesh is also known by a **local mesh name**,
chosen with `--mesh` or `WARREN_MESH` (default: the only mesh that has a
node key here, else `default`). The local name only picks the directories,
sockets and supervisor units; it never travels.

`warren mesh init [--node <name>]` starts a new mesh with this node as its first
member (it prints `node <name> started mesh <id>`; `-o json` prints the control
API's answer). `warren mesh join` and `warren node install --join-file` join an existing one.
Several meshes on one machine are several Warren processes, one per local
mesh name, with nothing shared but the lib directory.

## Identity

### The node key

On first start Warren makes an ed25519 key and keeps it in the mesh's state
directory as `node.key` (PEM, mode 0600). Warren refuses to start if the file
is readable by others. The public half, written `ed25519:<base64url, no
padding>`, is the node's **fingerprint**. Names are only labels for people:
the key is who a node is.

### The channel

Two nodes talk over a **channel**. A link plugin hands Warren a raw pipe to
the other machine (it can be anything: TCP, a tailnet, an SSH tunnel, a
relay). Warren then runs TLS 1.3 on that pipe, as a mutual handshake:

- ALPN `warren/1`.
- Each side sends a self-signed ed25519 certificate made from its node key.
- Neither side checks a certificate authority. The TLS layer only checks that
  the certificate is ed25519 and self-signed. Whose key it is gets decided
  next, against the membership the node holds.
- On a channel this node answers, TLS and the first request's headers must
  arrive within 5 seconds of Warren taking the channel from the link, and
  the body and answer then have 10 seconds. Warren takes it after any wait
  of up to 3 s for one of its address's handshake slots, so the clock
  starts once the channel holds a slot; the opener's own 10 seconds cover
  the wait too. A channel this node opens gives TLS and the first request
  10 seconds. The first request has a 16 KiB header limit and a 1 MiB body
  limit (above 128 KiB only within a budget shared by the node, see
  Limits).

So a link only ever carries ciphertext. A link, a relay or a router cannot
make a node look like a member without the member's private key.

After TLS, the opener sends one HTTP/1.1 request, `POST /v1/peer/open`, with
a JSON body (see [peer-objects.yaml](openapi/peer-objects.yaml)):

```
{"purpose": "peer", "mesh": "<mesh id>", "chain": [<signed member endorsements>]}
```

`purpose` is `peer` (a session that carries sync and calls), `stream` (one
service stream) or `join`. `chain` is the opener's membership path: the
`member` Endorsements from the genesis to its key, at most 64
(`member.MaxDepth`). It lets a node admitted a moment ago be accepted by
members that have not synced its endorsement yet; it never replaces newer
evidence the answering node holds. A channel whose TLS key is the answering
node's own is closed without an answer. Otherwise the answering node refuses
with a JSON error and the code in `X-Warren-Error`:

| Status | Code | When |
|---|---|---|
| 400 | `bad-request` | bad method or body, unknown purpose, a mesh id that is not 32 base32 characters, a chain over 64 endorsements, a missing `Upgrade` |
| 403 | `refused` | the node's NodePolicy has `listen: false` |
| 403 | `not-member` | the key is not an active member of this node's mesh (a wrong mesh included) |
| 403 | `proof-too-large` | the answering node's own membership path does not fit the answer |
| 409 | `session` | the session could not be set up |
| 503 | `not-available` | the node could not read its policy or store, or is shutting down |
| 403 | `join-refused` | join: this node is in no mesh, a different mesh, leaving, not active, or the joining key has left |
| 409 | `join-refused` | join: the sponsor would not sign (the name is held by an active member, the sponsor already sponsors 256 members, the store is full) |
| 403 | `untrusted` | join: the invite or the admission plugins refused, or 4 joins are already running |
| 404 | `no-target` | an unknown peer endpoint |

A `stream` open is refused by the service layer with `403 refused`, `403
unendorsed`, `404 no-target`, `429 busy` or `502 offline` ([Services and streams](#services-and-streams)).

A `peer` open that succeeds is answered `101` with the answering node's own
membership path, and the pipe switches to HTTP/2. The opener then dials a
second pipe, runs TLS again and sends `POST /v1/peer/reverse-open` with both
keys, the mesh and a single-use nonce from the first answer; on that pipe the
roles swap. So each side of a session is an HTTP/2 client on one pipe, and a
node that only dials (`listen: false`) can still be called by the nodes it
dialled. Retiring either pipe retires the pair.

## Objects

Everything Warren knows about the mesh, and everything it is told to run, is a
**signed object**: a manifest with `apiVersion`, `kind`, `metadata` and either
`spec` (a wish) or `body` (a fact).

```yaml
apiVersion: warren/v1              # plugin roles: plugin.warren/v1
kind: Service
metadata:
  name: chat
  scope: ed25519:...               # whose object it is
  created: "01764582011123456789/00000"
  uid: q7k2f9...                   # computed
  labels: {app: chat}
spec: {program: chat, protocols: [chat/1], allow: ["*@*"]}
```

An object's identity is (kind, scope, name). Each signed version travels in
an **envelope**:

```json
{"payload": "<base64url of the payload bytes>",
 "sig": "<base64url ed25519 over 'warren-object-v1' 0x00 payload bytes>",
 "opSig": null}
```

The payload is `{object, signer, seq, hlc, mesh, deleted}`. Warren keeps and
forwards the exact signed bytes; the **digest** (`sha256:<hex>` of the payload
bytes) names one exact version everywhere. `hlc` is a hybrid logical clock
(unix nanoseconds and a counter). The `uid` is a hash of kind, scope, name
and `created`, recomputed by every receiver, so a recreated object gets a new
uid. For each (identity, signer) a node keeps the signer's best version by
(seq, hlc, digest). A delete is a tombstone (`deleted: true`). `opSig` is
reserved for an operator signature and unused. One payload is at most 256
KiB.

The kinds (`internal/object/object.go`):

| Kind | Scope | Writers |
|---|---|---|
| Program, ExternalProgram, Service, Child | the node it runs on | the node commits; members request |
| Link, Admission, Supervisor, StoreAccess (`plugin.warren/v1`) | the node | the same |
| NodePolicy, Node | the node | the same |
| Distribution, Rollout, Secret, ServiceName | the creator | the creator only |
| Endorsement | the endorser | the endorser |
| Leave | the leaving node | that node |
| Status | the publishing node | that node |

An unknown kind or apiVersion is refused and not stored.

A node's own Status objects each belong to the owner of their name's prefix:
`program` (a Program or ExternalProgram of that name exists, committed or
staged),
`distribution` (the Distribution's uid still concerns the node, see
[updates.md](updates.md)), `rollout` (the Rollout is still its creator's live
version), `refused` (a refusal is still to be shown), `node` (`node.summary`
and `node.lockout-guard`) and `x` (the program behind `x.<program>` still
exists, committed or staged, as a staged Program runs). Each owner answers from the store, not from a memory of what was
published, and one sweep tombstones every own Status no owner wants, also
after a restart. Statuses are republished every 15 days so they do not age
out; only the ones the sweep keeps are.

### Committed state and requests

For a node-scoped kind, only versions signed by the node itself (the target)
are its **committed** state. A version of the same identity signed by any
other member is a **request**: a proposal the target judges. A request
carries `warren/base`, the digest of the target's committed version it was
based on (`none` if the target never had one). The target evaluates it in
this order: the signer is an active member; the committed **NodePolicy**
accepts the signer for that kind; the base matches, then the uid; no unknown
spec fields; no lockout guard or self-update holds remote commits; for
guarded kinds, the signer has a direct channel. If all pass, the target
signs the object itself with `warren/by: <signer>` and `warren/request:
<digest>` added, in a new numbered **generation** (one transaction of
committed changes with before and after digests).

The outcome is stored per request digest: `committed`, `stale-base`,
`not-accepted`, `unknown-field`, `uid-mismatch`, `expired` (a request more
than 24 hours behind the target's clock) and `superseded` are final; `held`
and `waiting-for-signer` are retried. The requester reads it with `GET
/v1/peer/requests/<digest>`. `warren apply|delete|stop|start --node <n>`
sends requests and waits for their outcomes. Revoking a signer never changes
committed state; `warren delete --by <key>` removes what a key deployed.

A NodePolicy holds:

- `accept`: rules `{name, kinds, from}`, each letting the keys or endorsed
  claims in `from` request the listed kinds. `kinds: ["*"]` is full
  management of the node and must name exact keys. `Distribution` and
  `Secret` are creator grants, and `logs` and `status` grant the remote
  reads.
- `inbound`: peer rules that narrow who may open streams to this node
  (default: everyone the Services allow).
- `listen` (default true): `false` answers no channel opens; the node only
  dials.
- `relay` (default true): `false` serves a peer only versions signed by this
  node or by the caller.

A node without a NodePolicy accepts nothing remote. `warren node install` writes
one with an empty `accept`, plus a rule named `admin` with `kinds: ["*"]`
for `--grant <key>`, which `burrow` passes for the burrowing key unless
`--unmanaged` is given.

### Storage

Per mesh, `<state>/<mesh>/journal.log` is the commit point and
`<state>/<mesh>/warren.db` (SQLite in WAL mode) the queryable copy. Every
transition (local versions it creates, the generation, request outcomes that
commit, revocations, Leaves, guard and attempt decisions, the clock floor, the
sequence counter) is appended to the journal with checksums and fsynced before
it is committed to SQLite; a start replays the journal from the last applied
entry. A torn final frame is truncated; any other bad entry stops the start.
Before a schema migration, and when a new Warren takes over in a self-update,
Warren writes a snapshot into `snapshots/`; `warren node db rollback` restores one
through the supervisor. `store.lock` keeps a second process off the same
store. Quotas are in [Limits](#limits).

## Membership

Membership is not a table. It is derived from signed **Endorsements**: an
Endorsement says that its endorser vouches for a claim about a subject key.
The claims are `member`, `name`, `label:<k>=<v>` and `ServiceName:<uid>`
(`operator` is reserved). A version is accepted only if its signer may write
the identity and is an active member, except the Endorsements and Leaves that
membership itself is built from.

- **Genesis.** `warren mesh init` signs the node's own `member` Endorsement of
  itself, with its name, at seq 1. Its uid is the mesh id, and each node pins
  the genesis when it creates or joins the mesh.
- **Reachability.** A key is a member while a path of live, unexpired
  `member` Endorsements leads from the genesis to it, each signed by a key on
  such a path, at most 64 deep. Only the 256 oldest live `member`
  Endorsements of one endorser count. A key that left lists in its Leave the
  Endorsements that stay valid. **Active member** = reachable and not left.
  Losing active membership closes that key's channels and streams and voids
  its pending requests; programs it deployed keep running.
- **Names.** The sponsor's `member` Endorsement carries the name the key was
  admitted under, and the node writes a `name` Endorsement of itself with
  that name. A key's name is its own `name` claim while it equals the name of
  a live `member` Endorsement on a path to it; another signer's Endorsement
  never names a key. A name held by more than one active member does not
  resolve to either: it matches nothing and `warren status` lists it under
  `nameConflicts`. Warren uses keys in the protocol and names only for
  display, addresses and selectors.
- **Labels and ServiceNames.** `label:` claims can be made by any member
  about any key; selectors say whose endorsements count (`by`). A
  `ServiceName:<uid>` claim follows the ServiceName's own chain of
  Endorsements from its founder ([service-api.md](service-api.md)).

There is no founder role, no admin node and no quorum. The first node has no
rights the others lack.

### Join and admission

A new node joins by contacting a member over any link route and sending
`purpose: "join"`. The member (the **sponsor**) decides:

1. A **valid invite code** counts as an `accept` for the name it was issued
   for (or, if it names none, the name the joiner asked for).
2. Every **admission plugin** is asked too ([admission-api.md](admission-api.md))
   and answers `accept`, `reject` or `pass`. An Admission role has a verdict
   timeout of 10 s by default, at most 60 s; no answer counts as a `reject`
   (error `timeout`).
3. Any `reject` refuses. Otherwise at least one `accept` is needed, and every
   accept that names the node must name it the same. A valid code does not
   override a plugin's `reject`.

At most 4 joins run at once on one sponsor; a fifth is refused. If admitted,
the sponsor signs a `member` Endorsement with the name and answers with the
genesis and the path to the new key. The joiner checks it and pins the mesh.
Joining is mutual: the joiner asks its own admission plugins about the node it
reached (direction `out`), and with an invite it also checks that the key it
reached is the inviter's.

The joiner also sends its own address on the link it joins over (the link's
`self.address`, when it has one). After signing, the sponsor keeps that
address as a durable route back to the new member on the link the join
arrived on, at most 256 of them, one per key and link. So a sponsor whose
link lists no peers, such as TCP without `--peer`, can still dial the nodes
it admitted and open streams to them. Only the node that admitted a key keeps
its route, and a changed address from that node is applied at once.

Members share these routes so that nodes with different sponsors (two
servers burrowed from one laptop, say) reach each other. A node asks every
member it has a session with for the routes that member learned from the
joins it admitted (`GET /v1/peer/routes`), when the session comes up and
every five minutes while it lasts. It keeps a route to node K only when it
comes from the member that admitted K, never in place of a route of its own
to K, at most 256 shared routes, and only on a link of the same name that it
runs. A shared route is kept and dropped like a learned one, below, and is
used only once the node at the address proves K's key. A member running
an older Warren answers 404 and shares nothing. The route
goes when the key stops being an active member, or when the address answers
as another key or as this node itself. A node that is merely offline keeps
its route. While the route's key is known the sponsor probes it on the member
backoff, every 30 seconds at most; a route with no key yet (after a sponsor
restart, say) is on the slower unknown node backoff, once in ten minutes at
most, until it answers. A known
limit: an address that now belongs to something that is not a Warren stays on
the member backoff (a probe every 30 seconds at most) until the key stops
being an active member.

Several routes can name one address: a node keeps a candidate per key there,
its own and shared ones side by side, and only a dial's proof decides, after
which the candidates for other keys go and the surviving one is recorded as
proven (also across restarts). This node's own routes and the shared ones
are separate groups of 256 each, and in each group every giver (this node
for its own, each member for the routes it shares) has a fair share: the
cap divided by the givers that hold entries. At the cap a node evicts from the
giver holding the most entries, which is over its share, and only from that
giver: its oldest unproven route first, else its oldest proven one. So one
member that floods, with routes that are all proven, can only push out its
own, and a giver under its share loses nothing.

An invite code is `wrn1.` followed by base64url JSON with the mesh, the node
name, the link and route address of the inviter, the inviter's key and a
secret. The inviter keeps only a hash of the secret with an expiry (15
minutes by default). The first key that redeems an invite owns it and may
redeem it again until it expires (so a lost reply can be retried).

With the Tailscale plugin a joiner needs no code: both sides' admission
plugins check the tailnet tag and that the claimed node name is the tailnet
machine name.

### Leaving

`warren mesh leave` (`POST /v1/control/leave`) freezes publishing and signs a
**Leave** object (`Leave/<self>/node`, never deleted). Its body is the
inventory: the digests (at most 2000) of the node's Endorsements,
Distributions, Rollouts, Secrets and ServiceNames that stay valid after it
leaves. The exact Leave and the listed versions are sent with `POST
/v1/peer/leave` until a peer answers that it stored them durably; until then
the node keeps all its state, and a restart sends the same signed bytes
again. Then Warren stops every program and wipes the mesh's state directory:
`node.key`, `warren.db*`, `journal.log*`, `snapshots/`, `store.lock`,
`install.json` and `burrow/`. Two different Leaves of one key are an
equivocation: nodes keep both and invalidate every version of that key. A
member can only leave itself; nobody can remove another member.

## Sync

Objects spread over peer sessions. Each side long-polls `GET
/v1/peer/objects?since=&epoch=&wait=25` on the pipe where it is the client.
A page holds at most 128 objects and 1 MiB, with `{epoch, visibility, next,
more, objects}`. The receiver keeps a cursor per (peer, epoch) and advances it
only after the page is stored; the serving node changes the epoch when what it
exports to that caller changes (its `relay` setting, the caller's
membership), which restarts the scan. A full scan runs daily, and a single
identity can be refetched (`?key=&signer=`). Receivers deduplicate by digest.

A node stores everything it accepts, so objects pass through: if `a` talks
to `b` and `b` to `c`, `c` gets `a`'s objects although `a` and `c` never
connect. With `relay: false` a node serves only its own versions and the
caller's, and forwards nothing for others.

A version signed more than 60 s ahead of local wall time is parked and
retried later. A version of an unknown signer is parked too, within the
parking limits, until the membership that admits the signer arrives.

## Links and routes

A **link** is a Program filling a `Link` role (see [link-api.md](link-api.md)).
Warren serves `link.sock` in the program's directory; the plugin serves
`dial.sock` there. On `link.sock` the plugin reads its config (`GET
/v1/link/config`), holds `PUT /v1/link/routes` open with the **routes** it can
try (a name hint and an address only the link understands), and hands over
channels that others opened to this machine (`POST /v1/link/channels`).
Warren dials a route by asking `dial.sock` for a raw pipe.

Warren keeps a state for every route: `up` (it led to a member this node
has a session with, over this route or, while it waits, another one), `no
warren` (nothing answered with a channel), `not member`, `self` (the route
leads back to this node), `lost` (a session dropped) and `link down` (its
link is not up, for example its program is stopped). The session loop leaves
a waiting route's address unchecked while the session lasts. A stream dials
the address and records dial failures for route ordering while its caller's
context is active. A route of a link that is down stays if it was pinned or
learned, keeps its backoff, and is dialled again once the link is back.
Every 500 ms Warren dials the routes that are due:

- A route that leads to a member is retried after 1 second, doubling to 30
  seconds.
- A route with no Warren, or no member, behind it is retried after 30
  seconds, doubling to 10 minutes.
- At most one session per member is kept. A route to a member that already
  has one waits.
- After a session that lasted more than 5 seconds (or was closed by a
  lockout guard), the side that dialled redials at once.

Besides the routes a link reports, Warren keeps the route of an installed
node to its sponsor (from the invite), the routes back to the nodes it
sponsored and the routes its members shared of the nodes they sponsored
([Join and admission](#join-and-admission)).

Several links can run at once (for example `tcp` and `ts`); routes are per
link. A stream opens a channel of its own on a route to the member, on a link
that is up: one on the link that carries the member's session first, then an
`up` one. A failed stream dial moves the route behind its equals for 30
seconds, or until a successful stream or session dial on that route. Link
and address break ties. When a route fails before the open is sent (the dial,
the handshake, another key), the stream tries the next route. Once the open
is sent, the attempt ends on that route. The WireGuard link
(`wireguard-netstack`) lists a route to a member only after the first
handshake with it, and Warren, which keeps one session per
member, moves a mesh onto it when the other links of that member are stopped
([install.md](install.md#wireguard-link)). Warren only talks to members it
reaches directly over a route. Objects spread through other members (above);
streams and the service directory do not.

### Stream liveness and cost

A stream is its own channel: a link connection, a mutual TLS handshake and a
request that upgrades to raw bytes. Nothing on that path has an idle timeout
(the timeouts that exist bound the handshake and the open, and are cleared
once the stream is up; the 5 and 10 second limits on incoming channels apply
before the open is proved). The `IdleTimeout` in the supervisor API is that
local API's and does not touch streams.

A quiet stream cannot tell that its peer is gone, so liveness is the
session's job. Each session to a peer runs HTTP/2 over two pipes. A pipe
pings after 2 seconds without a frame and closes after a ping stays
unanswered for 4 seconds, so a dead peer is declared in about 6 seconds
(the answer can queue behind a sync page on a slow link, hence the generous
timeout). An idle session costs about 145 bytes per second in each direction
per peer on TCP, more over WireGuard, and a ping every 2 seconds keeps a
phone's radio awake.

A pipe that ends is judged by silence, not by its error: when h2 gives up on a
ping this node shuts the socket down, which reads as an EOF exactly as a far
close does. The session is lost if nothing arrived on the pipe for longer than
the ping interval plus half the answer timeout (a live peer is heard every
couple of seconds and a far close is assumed to arrive within one ping round),
or if a read or write on a TCP pipe failed with a reset (a far host that
rebooted, or a NAT or firewall that lost the flow, answers with one; on a unix
socket link a reset only means the far end closed with data unread). Silence is
measured with a clock that keeps running while the machine is suspended. A
pipe that never carried data, such as the idle second session of a pair (only
one of the two sessions pulls, and the far server closes the one that sends no
request after 10 seconds), is never a loss. A
session this node closed on purpose (`Session.Close`: a guard, a policy
change, a close from the API) is never judged. A session that ended by an
error, a stop or a cancelled context is, and a healthy one is not lost by it.
Nor is a pipe the far node closed, as a guard, a failed sync or a policy change
there does.

The threshold is a trade-off. It sits inside the range a healthy but stalled
pipe can reach (an answer queued behind a large sync page), where a far close
would read as lost, and a far close whose FIN is lost and retransmitted later
reads as lost too. Both are rare and cost an unneeded reopen. Limiting what
the pipes keep unsent (`TCP_NOTSENT_LOWAT`) is a possible follow-up.

A lost session interrupts every stream to and from that member over the same
link (`lostChan`, keyed by member and link, in the stream guard). It also ends
the streams on the member's other links when the member has no live session
left on any link (a stream dial falls back to another link, and nothing else
would end those); while a session runs elsewhere the member is alive and they
stay. So streams on a link that has a live session stay when another link
goes silent. Sessions are one per member and direction, so a member that roams
to a new link cannot have a session there in the same direction until the old
one is dropped: streams opened on the new link during the up to 6 seconds
before the old session is declared lost can be reset, unless the session of the
other direction already runs on the new link. A session still handshaking counts as live, so if the member's last live
session then ends without being judged lost (a handshake timeout, a guard or
policy close, or an end with recent data), streams on links without a session
are not reset by Warren: the service's own in-stream ping catches that. The
interrupt is an abort of the
local socket, so the caller sees the stream end (EOF on a read, a broken pipe
on a write). The table has an entry per member and link a stream was opened on.
A stream opened while no session to the member is up gets the signal if a
session comes up later and is lost. Streams carry no pings of their own: a
service that needs an end to end check does it inside the stream.

Opening a stream to a remote service over an up link costs one link dial, one
mutual TLS handshake (1 round trip on TLS 1.3), one upgrade request (1 round
trip) and the dial of the target's socket on the far node: about 3 round trips
on a TCP link, plus CPU. Over an in-memory pipe, with no network, an open took
1.1 to 2.4 ms on a development machine, so on a LAN or the internet the round
trips dominate. Reusing the session's connection would need a stream framing
inside HTTP/2 with half close and interrupt semantics, which is a redesign,
and is not done.

## Services and streams

A **Service** object gives a Program an address in the mesh, `service@node`:
the Service's name and the node's name, for example `chat@server`. A Child's
service is `service@child.node`. Its spec:

| Field | Meaning |
|---|---|
| `program` | the Program behind it (at most one Service per Program) |
| `protocols` | names such as `chat/1` |
| `allow` | peer rules: who may open streams to it |
| `reach` | peer rules: which services it may open streams to |
| `sockets: {to: true}` | also make `to/` sockets for what `reach` allows (default false) |
| `inbound` | `stream` (default) or `raw` |
| `listen` | for `raw`: the socket the program listens on |
| `serviceName` | the full uid of a ServiceName the Service pins |

A Service's program is a Program, and a Program runs one executable: a `path`
on the node or an `artifact` by sha256 (a Service may carry the `path` as a
shorthand, see [control-api.md](control-api.md)). Warren checks a running
process by the sha256 of its executable image, so the executable must be a
binary, never a script that starts with `#!`: the image of a script is its
interpreter, and the check would fail and restart the program forever. Warren
refuses such a file with `<path> is a script (#!); Warren runs only
executables it can check by hash. Use the interpreter as the path and the
script as an argument, for example path: /usr/bin/python3, args: [app.py]`.
`warren artifact add`, `warren bundle` and `warren preset build` refuse it, so
does an apply whose path is a script on the applying node, and a node that
finds a script at the path when it comes to start the program does not start
it and shows the message as the program's failed detail in `warren status`.
The interpreter as the path with the script as an argument is accepted.
For the same reason a program must not exec another binary (a wrapper such as
`sh -c "exec app"`, `env` or `nice`): the supervisor stops a process whose
image is not the checked executable, counts it as a failed start and shows
`the program ran an executable other than the one Warren checked by hash` as
the program's detail, with the fix (point the path at the real executable) and
the path last.

A **peer rule** ([sdk/go/selector](../sdk/go/selector/peer.go)) is either a string,
an address glob such as `chat@*` or `*@server`, or a map whose set fields must
all hold: `address`, `name`, `labels`, `protocol`, `verified`, `serviceName`,
`node` (a node selector) and `operator`. A Service has at most 256 rules in
`allow` and in `reach`.

### Directory

Directory entries come only from the hosting node. Each node serves the list
of its own services (name, labels, annotations, protocols, `up`) on every
peer session, and each side long-polls the other's with `GET
/v1/peer/services?since=&wait=25` ([peer.yaml](openapi/peer.yaml)). A node
polls each member at most once a second, and backs off up to 30 s while a
member answers early without a change (in under half of the 25 s it asked
for). A poll held that long, as an idle member holds it, is followed by the
next at once. Entries for a node disappear when its
session ends. A program asks the directory
with `GET /v1/service/query` ([service-api.md](service-api.md)).

A service is **up** when its current instance holds a presence (`PUT
/v1/service/presence` on `service.sock`, for `inbound: stream`), or while the
supervisor reports its program running (`inbound: raw`, which has no
presence).

### allow, reach and NodePolicy inbound

`allow` is checked on the node that holds the service, when a stream is
opened, against the caller: its service name, the labels of its directory
entry, the protocol asked for, the node it runs on and its claims. An empty
`allow` lets in only the local operator. The node's NodePolicy `inbound`
rules must also hold for a stream from another node. Streams already open are
checked again when the rules, the caller's facts or membership change, and
closed when they no longer pass.

`reach` is checked on the calling node: a service may open streams only to
targets its `reach` matches, and gets `to/` sockets for them only with
`sockets: {to: true}`. The default is nothing.

### Inbound: `in.sock` and raw

For `inbound: stream` the program's instance listens on `i<n>/in.sock` in
the program directory. For each stream Warren connects and sends one request:

```
POST /v1/stream HTTP/1.1
Host: warren
Connection: Upgrade
Upgrade: warren-stream
X-Warren-From: chat@server
X-Warren-To: chat@laptop
X-Warren-Protocol: chat/1
X-Warren-Stream: 9f1c2a7b40d3e865
```

plus caller facts Warren sets itself (`X-Warren-Caller-Key`,
`X-Warren-Caller-Labels`, and `X-Warren-Verified` when both sides hold the
pinned ServiceName). The instance answers `101 Switching Protocols` and from
then on the connection carries raw bytes, or refuses with an error status and
a JSON body ([service-api.md](service-api.md)).

For `inbound: raw` the Service names the socket the program listens on
(`listen`). Warren connects to it and copies bytes at once, with no request
and no caller information. This is for programs that know nothing about
Warren; `allow` is still checked first. `listen` must be an absolute, clean
path; under the runtime directory it may only lie in the program's own
directory and not on anything Warren serves there. A path outside the runtime
directory is accepted only for a Service the node applied itself, not for one
committed from another member's request. The path is checked again, with
symlinks resolved, every time a stream is delivered.

### Outbound: `service.sock` and `to/` sockets

A service opens a stream in two ways:

- `POST /v1/service/streams` on its `service.sock`, with the target in the
  `X-Warren-To` header, upgraded to a raw pipe.
- Connect to `to/<service>@<node>.sock` in its program directory (with
  `sockets: {to: true}`). The connection is the stream. There is no request:
  any program that can open a unix socket can use it.

Warren keeps the `to/` directory in line with the directory: one socket per
entry that `reach` matches (never the service itself), at most 256.

### Operators and remote calls

The **operator** is whoever can reach `control.sock` and `admin/to/`, which is
any process of the user. `admin/to/` has a socket for every service in the
directory. On this node an operator stream carries the caller `admin@<node>`
and counts as an operator in peer rules (`operator: true`), so an empty
`allow` lets it in. `admin` is refused on every stream that arrives from
another node. An operator stream to another node is sent as
`warren@<node>`: the remote service must allow it explicitly (for example
`warren@laptop`), and it is never an operator there.

### What a stream is

A stream to another node is one new channel (one TLS connection) opened for
that stream alone, then `POST /v1/peer/open` with `purpose: "stream"` and the
headers `X-Warren-To`, `X-Warren-From`, `X-Warren-Protocol` and
`X-Warren-Stream`. The answering node takes the caller from the TLS key (the
`From` must name that node, or a Child of it), checks `allow` and `inbound`,
connects to the service, and answers `101`. The two ends are then joined
byte for byte. A stream on the same node skips the channel.

A stream is a plain, full-duplex byte pipe. **Half close** is passed on: when
one side stops writing, Warren passes that on through every hop (unix socket,
TLS close-notify, the link's pipe) and the other side reads end-of-file but
can still write. The stream is closed when both directions have ended.
Warren never reads or changes the bytes.

When a stream cannot be opened, the caller gets a JSON error
([service-api.md](service-api.md#errors)): `403 refused`, `403 unendorsed`, `404 no-target`,
`429 busy`, `502 offline` (the service does not accept connections), `504
lost`.

### Children

A **Child** is a sandbox on this node (a container, another runner) with no
Warren inside, addressed as `<child>.<node>`. Warren makes
`children/<child>/to/` with `<svc>@<node>.sock` sockets for the Child's
`reach`, and `children/<child>/serve/`, the only part the sandbox writes. A
process in the sandbox listens on `serve/<service>.sock` to serve
`<service>@<child>.<node>`; Warren checks, without following symlinks, that
it is a socket in a directory owned by the user before connecting. Outbound
streams from a Child carry the caller `-@<child>.<node>`. A node has at most
16 Children. A program with a StoreAccess role that has `children: true` may
create and delete Children through `store.sock`. See
[service-api.md](service-api.md#children).

## Store access

A Program with a **StoreAccess** role gets `store.sock`
([store-api.md](store-api.md)): it reads and watches the objects of the kinds
in `read` (valid mesh objects and this node's committed ones), publishes its
own Status objects (`x.<program>.*`) when `write: [Status]`, manages Children
with `children: true`, and with `apply: true` applies Distributions and moves
artifacts (what the update plugin uses), and with `keys: true` asks for keys
derived from the node key, one per mesh, program and purpose (what a link
plugin uses for its own key), and with `secrets: true` keeps Secrets of its own,
sealed to this node alone. Any role may ask `store.sock` which mesh, node
and program it is. A node that has begun to leave still answers reads (and
derivations) to its programs, so a link that restarts mid-leave can carry the
Leave out; every write stays refused, and so does reading a Secret's values.

## Secrets

A Secret carries values, encrypted, to the programs that name it on the
nodes its creator selects. The creator seals a data key to each selected
node with HPKE over an X25519 key derived from the node key, and keeps the
recipients current; each node delivers to a program only what passes its
delivery gate, as files (`i<n>/secrets/`), on `service.sock`, or in the
environment. See [secrets.md](secrets.md).

## Supervision

Warren starts nothing. A **supervisor** is a separate program that starts
Warren and then runs what Warren's desired set says. See
[supervisor-api.md](supervisor-api.md).

- **Boot.** `warren node install` installs the supervisor with a boot entry that
  starts it at login: a systemd user unit `warren-<plugin>-<mesh>.service`
  on Linux (`warren-systemd-<mesh>.service` or `warren-exec-<mesh>.service`),
  a launchd agent on macOS, and on Windows a Scheduled Task command that
  install prints. The supervisor reads `seed.yaml` in the mesh's state
  directory (which only it writes) and starts Warren from the binary named
  there.
- **Sockets.** Warren serves `supervisor.sock`; the supervisor connects,
  sends a handshake with the seed's token (plain HTTP; the answer carries a
  session header that every later request repeats), fetches the desired set
  and reports the status of every instance, until Warren has accepted that
  it `ended`. The supervisor serves
  `lifecycle.sock`: logs, stop, rollback, and the self-update phases.
- **Desired set.** One entry per Program that should run: the spec, the binary
  (path and sha256) and a digest. A changed digest means a new instance. A
  replace starts the new instance in its own `i<n>/` directory, moves routing
  when it is ready (by presence, socket or start, per `replace.ready`) and
  stops the old one after the grace period.
- **Restarts.** An instance that exits is restarted after 150 ms, doubling
  up to 30 s; the backoff starts afresh once an instance has run for 30 s,
  as for Warren itself. A stop waits `stopTimeout` (default 20 s, at most 10 minutes)
  before killing, in the background: the other programs are supervised
  meanwhile. `replace.grace` is at most 24 hours. Warren refuses longer
  values when a Program is applied.
- **Self-update.** The supervisor also runs Warren's own upgrades: it checks
  the new binary against a copy of the database, keeps a snapshot, starts the
  new Warren, and rolls back to the old binary (and snapshot) when the new
  one does not become ready or is not confirmed in time. See
  [updates.md](updates.md).

The shared logic is in the Go SDK, [sdk/go/supervisor](../sdk/go/supervisor), with
[sdk/go/supervisor/process](../sdk/go/supervisor/process) as a backend for plain
processes. Two supervisors ship:

- `warren-systemd` runs each instance, Warren included, as a transient unit
  of the systemd **user** manager, `warren-<mesh>-<program>-<instance>-<nonce>.service`,
  with `Restart=no` and `RemainAfterExit=yes`: systemd keeps the exit status
  and the SDK decides about restarts.
- `warren-exec` runs plain child processes (process groups on unix, Job
  Objects on Windows). Its boot entry is a systemd user unit on Linux and a
  launchd agent on macOS; on Windows install prints a Scheduled Task command
  and starts the supervisor.

Both supervisors judge a launch's process with one observation primitive
(`sdk/go/internal/procobs`, exported to plugins as `process.Observe` in the SDK): a
launch is launching while its helper holds the launch lock, exited when a
process handle opened before any read (a pidfd on Linux) says so, and every
other read of the process only counts if it is still alive afterwards. An
exit is reported with the status its reaper recorded, never before the
reaper has recorded it. See
[supervisor-api.md](supervisor-api.md#observing-a-launchs-process).

The supervisor can be absent for a while. Programs keep running, and when it
returns it takes up the desired set again. `warren node install --supervisor
<name>` switches supervisors.

`warren node add <binary>` reads the template `<binary>.warren.yaml` beside the
binary (without `.exe`; programs are never run to ask) and applies the objects
in it. When a template's object already exists (on this node, or with `--node`
on the target as this node has it), add first asks who wrote it. Locally, an
object is this side's when it is staged or this node's operator applied it
(the daemon reports this as `local` in `GET /v1/control/objects`: no other
author, request or bundle); with `--node`, when this node requested it
(`warren/by` is this node's key, with no bundle and no owners), also after the
target's operator toggled it. An object someone else wrote (a requester, a
Distribution, a bundle, a program through `store.sock`, or the target's
operator) is left untouched and not sent, with a note naming its author, so
add never re-signs someone else's spec. An object of this side keeps its
labels and its annotations without `warren/` keys, and: a Program takes the
template's spec but keeps its `enabled`, with a note when anything else
changes; a plugin role (Link, Admission, Supervisor, StoreAccess) filled by
the same program keeps its spec, and one filled by another program takes the
template's spec and metadata, with a note; any other object (a Service, ...)
keeps its spec. When a kept spec differs from the template's, a note gives the
commands to change it: `warren get <kind> <name> -o manifest [--node X] > f`,
edit `f`, `warren apply -f f [--node X]`. Objects that do not exist yet are
the template's. A template Program whose name an ExternalProgram has, or the
other way round, is refused. add reads the objects and then applies, without a
compare-and-set, so a change made between the two is overwritten. A template sets no `shared`
or `config` section, so adding a plugin again never undoes the mesh's shared
values.

## Distributions, Rollouts and updates

A **Distribution** (scope: its creator) carries Programs, Services, Children
and plugin roles, inline or as a bundle per platform, to the nodes its
`nodes` selectors pick; each node applies it only as far as its NodePolicy
accepts the creator. A **Rollout** applies it in waves with health checks.
The update plugin (`warren-update`, protocol `warren-update/2`) fetches
artifacts by sha256 from other members and from https URLs and calls apply
on `store.sock`; Warren verifies every artifact and bundle and commits.
Warren upgrades itself through a Distribution of a signed `core:` preset.
Binaries and bundles are content-addressed in `<lib>/sha256/<hex>/<name>`.

A remote change to Link, Admission, Supervisor, StoreAccess, NodePolicy or a
program that fills a plugin role could lock its sender out of the node, so it
commits under the **lockout guard**: only while the sender has a direct
channel, it must become ready within 60 s and then be confirmed by the sender
over a fresh session within 120 s (or the request's `warren/guard`, at most
30 minutes), else the node rolls it back.

All of this is in [updates.md](updates.md); installing a node and
`burrow` (installing Warren on another machine over a link) are in
[install.md](install.md).

## Layers

Every package of the module is in one layer, and a package imports only its
own layer or a lower one. `go run ./scripts/layerlint` checks it (CI runs it
too); the map is `scripts/layerlint/layers.txt`.

| Layer | What goes here | May import |
|---|---|---|
| lib | Code that works unchanged in another project and names nothing of Warren: `sdk/go/lib/fsutil`, `own` (a network connection with one owner), `httpx` (serving on `own` connections), `joined` (goroutines and requests a WaitGroup counts), `h2c`, `hlc`, `semver`, `termsafe`, `upgrade` and `handover`. | lib |
| framework | Mechanisms and engines with no Warren nouns (process observation, loops, change sources). Declared in the layers file; `sdk/go/internal/procobs` (process observation) is the first, then `internal/keyeddirs` (directories keyed by name, removed in two phases). | lib, framework |
| vocabulary | Names Warren's nouns, holds no long-lived runtime state and opens no sockets: `object`, `grammar`, `nodekey`, `member`, `apierr`, `invite`, `burrowproof`, `seal`, `platform`, and the SDK's contract packages (`sdk/go`, `sdk/go/selector`, `sdk/go/version`, `sdk/go/store`, `sdk/go/fetch`, `sdk/go/link`, `sdk/go/admission`, `sdk/go/client`). | lib, framework, vocabulary |
| engine | A Warren subsystem with state and I/O: `store`, `receive`, `peer`, `mesh`, `svc`, `artifact`, `bundle`, `preset`, `admission`, `linkapi`, `supapi`, `sdk/go/supervisor` and its `process` backend, `sdk/go/link/bootstrap`, `sdk/go/link/tcplink`. | everything below |
| composition | `internal/daemon`: wires the engines together. | everything below |
| cmd | Programs: `cmd/...`, `plugins/...` and `scripts/...`. | everything below |
| test-only | Harnesses, fakes and end to end tests (`internal/e2e`, `scripts/installtest`, the Tailscale fakes, the stub standing in for the WireGuard link in root tests), and the test kit packages `sdk/go/testkit/testwait`, `conntest` (the connection conformance suite and leak check), `testfd`, `testproc`, `openapitest` and `warrentest` (the harness for Warren's own tests), and `sdk/go/meshtest`, the test helper outside projects use ([testing-with-warren.md](testing-with-warren.md)). | anything; imported only from test files and other test-only packages |

Further rules. lib has no baseline, ever. Test files may reach across layers
(a conformance test, an end to end test), except that the tests of lib and
framework packages stay within lib and framework. The public SDK (`sdk/go/...`)
imports nothing of the repository outside the SDK, and that rule has no
baseline; `sdk/go/exports_test.go` checks that no exported identifier of a
stable SDK package exposes a type from `sdk/go/lib`, `sdk/go/testkit` or
`sdk/go/internal`. A first-party plugin (`cmd/warren-*`, `plugins/...`)
imports from the repository only the SDK and its own packages. The SDK and
each plugin are Go modules of their own, built with the workspace off.

**The baseline** lists the violations that already existed. It may only
shrink: a new violation fails, and so does a baseline line that no longer
occurs, so fixing one means deleting its line.

**Placing a new package.** A package not in `layers.txt` fails the check.
Ask what it names. No Warren nouns and it could live in another project: lib.
No Warren nouns but it is a mechanism (a loop, a runner, a change source, an
observer): framework, and add the line to `layers.txt`. It names Warren's
nouns but holds no running state: vocabulary. It runs, stores or talks: engine.
Prefer the lowest layer that fits; if the imports force a higher one, that is
the layer. Subtrees of `cmd/` and `scripts/` are placed by their prefix.

**`internal/daemon` is the composition layer and is frozen as a home for
mechanisms.** It holds reconcile, distributions, gc, secrets, guards, status
publishing and the control and store APIs, and it grew by accretion. No new
caches, loops, backoffs or change fingerprints go in it. A mechanism goes in a
framework package; a new subsystem becomes an engine package that the daemon
wires up.

**`sdk/go/lib/platform` is placed honestly, not yet split.** It mixes OS calls
(the running executable, update support) with Warren's directory layout
(`dirs*.go` names "warren"), so it sits in vocabulary and `sdk/go/supervisor`
imports it from inside the SDK (it is under `sdk/go/lib`, outside the
compatibility promise). Future work: move the OS calls to lib and leave the
directory layout in vocabulary.

## Steady state

An idle node is quiet, and a test says so. In steady state (no object, file or
process changes), a Warren and its supervisor write no file except logs; start
no process; make store queries only from the daemon's loop (a tick every 2 s,
and a full pass every 10th tick, so every 20 s) and from the long polls and
changes that wake it; and make cross-process requests only as long polls or at
these stated rates: the supervisor asks Warren for the desired Programs and
reports their status every 150 ms in the Programs loop, and checks on Warren
every 150 ms in the runner loop (`sdk/go/supervisor/programs.go`, `run.go`). A
Program's published Status is also held back to one version per 10 s. Any new
periodic work names its rate in a constant and keeps to this contract.
`internal/e2e/idle` checks it: it runs a Warren and a supervisor with two
Programs, waits for them to settle, and fails if a file outside the logs
changes, appears or disappears, or a process starts, over a window longer than
a full pass. `store.Store.Queries` and `process.Starts` are the counters it
and other tests read. `os.Chtimes` is banned in production code outside
`sdk/go/lib/fsutil` by `go run ./scripts/testlint`, because a file's change time
is what every hash cache keys on.

## Limits

| Limit | Value |
|---|---|
| TLS handshake and request headers of an incoming channel; then its body and answer | 5 s from when Warren takes the channel (after any wait for an address slot); 10 s |
| TLS handshake and first request on a channel this node opens | 10 s |
| First request: headers; JSON body | 16 KiB; 1 MiB |
| Open bodies of channels not yet proved | 128 KiB each; larger ones (up to 1 MiB) share 8 MiB per node and are refused as `busy` once it is spent: at most about 24 MiB per node |
| Membership path in an open | 64 Endorsements |
| `member` Endorsements counted per endorser | 256 |
| Channels not yet past Warren's handshake | 128 per node; 64 per link, of which 8 per address (IPv6 by /64, so one IPv6 LAN counts as one address, like a NAT; loopback only the link's 64), with up to 32 more waiting 3 s for one |
| `warren-link-tcp` connections not yet handed to Warren | 256; 40 per address |
| Joins at once, per sponsor | 4 |
| Admission verdict | 10 s by default, at most 60 s |
| Routes per link | 1024 |
| Link dial (`dial.sock`), until Warren gives up | 30 s |
| Object payload | 256 KiB |
| Per signer | 8 MiB, 2000 live versions, 2000 tombstones of a remote signer |
| Store total | 64 MiB, of which the last 4 MiB only for security content |
| Parked versions | 100 per signer, 2000 rows, 16 MiB, 100 rows for all unknown signers |
| Leave inventory; `peer/leave` body | 2000 digests; 12 MiB |
| Sync page; long poll | 128 objects and 1 MiB; 25 s |
| Directory poll of one member | at most once a second; up to 30 s apart while early answers change nothing |
| Request age before `expired` | 24 h |
| Journal size before compaction | 64 MiB |
| Concurrent HTTP/2 streams on a peer or plugin session | 256 |
| Open streams per remote node | 256 in each direction |
| Open streams per local service (and for the operator) | 64 |
| `to/` sockets per directory | 256 |
| `allow` or `reach` rules per Service | 256 each |
| Children per node | 16 |
| Values per Secret; Secrets per Program | 256; 64 |
| A stream's open to another node | 60 s; 30 s from the service API or a `to/` socket |
| Status line and headers of the answer to a stream open (from another node or a service), a link dial, or an update plugin fetch | 64 KiB |
| Connecting to `in.sock`; the 101 from the service | 5 s; 10 s |
| Invite lifetime (default) | 15 min |
| Control API body | 64 KiB; `apply` and `secrets` 8 MiB, `delete` 1 MiB |
| `link.sock` routes body; supervisor status report | 1 MiB; 4 MiB |

A request over a limit gets `429 busy` (streams), `413 too-large` (a body
over its size limit) or `400 bad-request` (other sizes and counts); a full
store refuses new identities first. Operator APIs (the control API) refuse
fields they do not know with `400 bad-request`; every plugin-facing API
(link, admission, supervisor, service, store) and the peer protocol ignore
them ([openapi/README.md](openapi/README.md#unknown-fields)).

## State files

In the mesh's state directory (`<state>/<mesh>/`):

| File | Holds |
|---|---|
| `node.key` | the node's private key (PEM, 0600) |
| `journal.log` | the journal, the commit point |
| `warren.db` (with `-wal`, `-shm`) | the SQLite store: versions, generations, request outcomes, invites, peer labels, guards |
| `snapshots/` | database snapshots taken before migrations and self-updates |
| `store.lock` | held by the Warren that has the store open |
| `bundles/<sha256>/` | extracted bundles |
| `seed.yaml` | the supervisor's seed: mesh, directories, token, Warren binaries, a self-update attempt |
| `supervisor.lock`, `supervisor-programs.json` | the supervisor's lock and its instance records |
| `supervisor-switch.lock`, `supervisor-switch.json`, `.supervisor-install.yaml` | a supervisor switch: its lock, its durable record (both supervisors, the old seed, the phase) and the seed input handed to the candidate |
| `logs/<program>/<instance>.log` | program output, written by the supervisor: a running instance's log is truncated past 64 MiB, and the logs of the 32 newest stopped instances, 64 MiB in all, are kept |
| `install.json`, `install.lock` | the record of `warren node install`, so a retry resumes, and the lock that keeps two installs of one mesh apart |
| `burrow/` | `burrow` attempts, one per target |

In the lib directory, shared by every mesh: `sha256/<hex>/<name>` (binaries
and artifacts by content), `lock`, and `refs/<mesh>` (what each mesh still
needs, for garbage collection). The lib directory, `sha256/` and `refs/` are
made with mode 0700, and Warren refuses to store or run from them if one is
not private to the user: someone who could write there could swap a binary
between its hash check and its exec. Sharing the bytes does not share them
between meshes: a node serves its peers only artifacts its own mesh names and
answers any other digest as absent ([store-api.md](store-api.md#apply-distributions-and-move-artifacts)).

Everything else (the directory, routes, sessions, sockets) is rebuilt at
start.

## Threat model

**One user.** Warren, the supervisor, every program and the operator's
commands run as one user. There is no sudo anywhere and no privilege
boundary between them. Directories are 0700 and `control.sock`, `supervisor.sock` and
`lifecycle.sock` are 0600, which keeps other users out; within the user, any
process can open any socket. So whoever can reach `control.sock` is the
operator, and whoever can reach a service's socket can act as that service.

**Programs on a node are fully trusted.** A program a node runs can do
anything that node's user can, including reading `node.key`. Granting a
member the right to request workload kinds is granting it full control of
the node. Isolation, where it is wanted, comes from containers and sandboxes
(a Child), not from Warren.

**Keys and channels.** A node is its ed25519 key. Every channel is TLS 1.3
with both keys proved, inside whatever pipe the link gives, so links, relays
and networks see only ciphertext and cannot impersonate a member. They can
drop, delay or hide traffic, which Warren sees as a failed dial or a lost
session.

**Signed objects.** Every object is signed and kept as signed bytes;
receivers check the signature, the signer's right to write that identity and
its membership. Changes to a node from anyone but the node are requests that
the node judges against its own committed NodePolicy; nothing is committed on
a node without its own signature. A node without a NodePolicy grants nothing.
Revoking a member stops new requests from it but does not undo what it
committed.

**Lockout guard.** A remote change that could cut off its sender (links,
admission, supervision, store access, the policy itself, or a Warren upgrade)
rolls back unless the sender confirms it over a fresh channel in time.

**Release keys.** Presets and core bundles are signed with minisign. The
release keys are built into release binaries at link time (`warren preset
keys` lists them); a node also trusts the keys in its Node's `trust.keys` and
`--trust-key`. A Warren upgrade through a Distribution needs such a signature
and a creator granted `*`.

**Not defended (until operators exist):**

- A member can endorse many keys: the number one endorser counts is bounded,
  not stopped. Each of those keys can endorse more and has its own per-signer
  quota, so one member can fill every node's store (no per-sponsor quota
  would bound a tree of keys it holds). The node's own versions and
  membership evidence keep the last 4 MiB, but that is shared with every
  member's `member` and `name` Endorsements.
- A member whose endorser left or lost its key cannot be removed, the genesis
  key can never be removed, and a lost or stolen machine stays a member.
- A key's sponsor can take over its name, and any member can make a name
  ambiguous by claiming it too. Rules that must hold against a hostile member
  should use keys.
- An invite can be redeemed again after a database restore within its
  lifetime.
- A store filled by an attacker may hold a different set than its peers
  until space frees up.

## Not done yet

- **Operators.** An operator identity separate from node keys (a key
  unlocked by TOTP or a hardware key, signing as `opSig`) is only thought
  about: the envelope field and the `operator` claim are reserved.
- **Removing a lost machine.** A member can only leave itself; a lost or
  stolen machine cannot be removed by the others.
- **Forwarding.** Streams and the directory reach only members that are
  directly reachable over some link route.
- **Several users on one machine**, with programs as their own users.
- **Keyless trust.** Releases carry keyless cosign signatures and build
  provenance for checking by hand, but Warren decides trust by minisign
  release keys alone ([RELEASING.md](../RELEASING.md#keyless-signatures)).
