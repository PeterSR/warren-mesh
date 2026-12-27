# Layers and APIs

Warren is a stack of layers. Each layer has an API and a default
implementation, and the pluggable layers can be replaced without rebuilding
Warren. This document names the layers, the API of each, and the rules every
implementation follows. The APIs have their own documents; how the
pieces fit together is in [architecture.md](architecture.md).

## Constraints

- **No server.** No layer may need a dedicated server, broker, hub or quorum.
  Some members of the mesh may be publicly reachable and help others (relay,
  rendezvous), but that is a property of their config, not a role only they
  can hold, and losing one of them must not stop the mesh. On the open
  internet, two nodes behind NAT need *something* reachable to meet through;
  the rule is that this something is an ordinary member.
- **Every layer is pluggable**, through a documented API, out of process
  where that is practical, so a new network or a new way to vouch for a node
  needs no change to Warren and is not compiled into it. A shipped default
  is a plugin like any other, never folded into Warren.
- **Permissive licenses only** for anything built in: MIT, BSD, Apache-2.0,
  ISC. MPL-2.0 is accepted for a library used unmodified. A program that only
  runs as a separate process may have any license. Every module linked into a
  release binary is in `THIRD_PARTY_NOTICES`, which `go run ./scripts/notices`
  writes and CI checks.
- **No node is special.** There is no founder, admin node or quorum. Any
  member can admit new members and publish objects, but publishing a change
  for a node takes effect only where that node's own NodePolicy accepts it:
  on another node it is a request that the node judges and commits itself
  (see [architecture.md](architecture.md#committed-state-and-requests)). An
  operator identity separate from node keys comes later.

These rule out, among others: NATS and every other broker (a server), Nomad
and Consul (BUSL-1.1), and the NetBird management and relay servers (AGPL-3.0,
and servers).

## The layers

| # | Layer | API | Default |
|---|---|---|---|
| 1 | **Link**: reachability, NAT, bytes between machines | [link-api.md](link-api.md) | `warren-link-tcp`, `warren-link-ssh`, `warren-link-wireguard-netstack`, `warren-tailscale` (off by default) |
| 2 | **Identity**: which node is this | node keys, TLS 1.3 on every channel ([architecture.md](architecture.md#identity)) | Warren (not pluggable) |
| 3 | **Admission**: who may become a member | [admission-api.md](admission-api.md) | invite codes, `warren-tailscale` (tag and name) |
| 4 | **Membership and objects**: the member list and every other shared fact or wish | signed objects; membership from Endorsement and Leave objects ([architecture.md](architecture.md#membership)) | Warren (not pluggable) |
| 5 | **Directory**: what services exist | the peer protocol ([peer.yaml](openapi/peer.yaml)), queried through [service-api.md](service-api.md) | each node publishes its own services; peers long-poll |
| 6 | **Services and streams**: `service@node`, byte streams, `allow` and `reach` | [service-api.md](service-api.md) | Warren |
| 7 | **Local attachment**: program directories, sockets, store access, Secrets, Children | [service-api.md](service-api.md), [store-api.md](store-api.md), [control-api.md](control-api.md), [secrets.md](secrets.md) | Warren |
| 8 | **Supervision**: start Warren, run the programs, run Warren's self-updates | [supervisor-api.md](supervisor-api.md) | `warren-systemd`, `warren-exec` |
| 9 | **Distribution and updates** | Distribution and Rollout objects, bundles, presets, the store API ([updates.md](updates.md)) | the update plugin `warren-update` (`warren-update/2` over the store API) |

Layers 2, 4, 5, 6 and 7 are what Warren itself is. Nothing off the shelf does
that without a server. Layers 1, 3, 8 and 9 are APIs with shipped
defaults; anyone can bring their own.

## The Go SDK

The APIs are HTTP over unix sockets and can be spoken from any
language. For Go, the SDK under [sdk/go/](../sdk/go) carries them:

| Package | API |
|---|---|
| `sdk/go/client` | the service API (`service.sock`): presence, query, streams, secrets |
| `sdk/go/store` | the store API (`store.sock`) of a StoreAccess role |
| `sdk/go/supervisor` | the supervisor API, with `sdk/go/supervisor/process`, a backend for plain processes |
| `sdk/go/link` | the link API (`link.sock`, `dial.sock`), with `sdk/go/link/bootstrap` (the optional bootstrap protocol) and `sdk/go/link/tcplink` (a plain TCP link) |
| `sdk/go/admission` | the admission API (`admission.sock`) |
| `sdk/go/selector` | the selector and peer rule syntax objects carry, and the `warren:` URL of one service address |
| `sdk/go/fetch` | the URL fetch policy for artifacts |
| `sdk/go/version` | the release version |

The SDK is a Go module of its own (`sdk/go`, tagged `sdk/go/vX.Y.Z` with every
Warren release) and requires nothing else of this repository. Packages under
`sdk/go/lib` and `sdk/go/testkit` are shared by Warren and the SDK and are
outside its compatibility promise. First-party plugins live under `plugins/`,
each a module of its own that requires only the SDK; the compiler enforces it
with the workspace off (`GOWORK=off`, which every tool and CI job sets), and
`go run ./scripts/modules gen -check` and `go run ./scripts/layerlint` check it.

## Layer 1: links

A link only moves byte streams between machines. It says nothing about who is on
the other end. It tells Warren which routes it can try, dials addresses when
asked, and hands over pipes that others opened. Warren runs TLS 1.3 inside
each pipe and decides from the key who the other end is. So a link, a relay or
a network cannot forge a member.

A link is a Program named by a `Link` object. Warren serves `link.sock` in the
program's directory and the plugin serves `dial.sock` there. The shipped
links are `warren-tailscale`, `warren-link-tcp`, `warren-link-ssh` and
`warren-link-wireguard-netstack`. A new
network is a new program that speaks [link-api.md](link-api.md): a LAN,
another VPN, libp2p with hole punching.

### The end-to-end rule

> A node is known by a key. Every channel proves the key with a TLS handshake
> inside the link's pipe. Nothing between the two nodes (a relay, a link, another
> member) can produce that proof.

The worst a relay can do is drop, delay or hide traffic, which Warren sees as a
failed dial or a lost channel, never as a forged caller. Warren does not route:
a stream goes over a channel to a member it can reach directly. Relaying happens
below the link API, where Warren never sees it.

## Layer 3: admission

Identity is decided once, when a node joins, and proved by key afterwards.
Admission plugins answer only "should this key become a member with this name",
once per new node, with `accept`, `reject` or `pass`. A valid invite code is an
accept built into Warren. See [admission-api.md](admission-api.md) for the rule.

## Layer 4: membership and objects

Everything shared is a signed object, kept and forwarded as the exact signed
bytes. Membership is derived from `member` Endorsements on a path from the
pinned genesis, and from Leave objects; a key's name from its own `name`
Endorsement. Objects spread over peer sessions with cursors, so they pass
through members that two nodes have in common. Node-scoped objects become a
node's state only when the node signs them itself; anything another member
signs for it is a request that its NodePolicy judges.

## Layers 5 and 6: directory, services, streams

Each node is the only writer of its own directory entries. Peers long-poll
them, so the directory needs no consensus and no server. Streams are raw byte
pipes, one TLS channel each, with half close passed on. The directory becomes
an out-of-process API only when a second implementation is needed (for
example gossip with hashicorp/memberlist, MPL-2.0, for meshes much larger
than long polls suit).

What Warren does not do is place services: it never decides which node runs
what, and never moves a service to another node when one fails. Each node's
committed objects, and the Distributions it accepts, say what runs there.

## Layer 7: local attachment

Each Program gets a directory `<runtime>/<mesh>/programs/<program>/` with the
sockets of its roles: `service.sock` for a Service, `link.sock` and
`dial.sock` for a Link, `admission.sock` for an Admission role, `store.sock`
for a StoreAccess role ([store-api.md](store-api.md)), and one `i<n>/`
directory per running instance with its `in.sock` and delivered Secrets
([secrets.md](secrets.md)). A Child gets `children/<child>/` with `to/`
sockets and a `serve/` directory, for a sandbox that has no Warren inside.

## Layer 8: supervision

Warren starts nothing. The supervisor is installed with a boot entry, starts
Warren from the binary in its seed, and then runs what Warren's desired set
says, reporting status on `supervisor.sock`. It also runs Warren's
self-updates: the upgrade check, the takeover, and the rollback to the old
binary and snapshot when the new one fails. The shared logic is in
`sdk/go/supervisor`; the shipped supervisors use systemd user units
(`warren-systemd`) or plain processes (`warren-exec`).

## Layer 9: updates

Distributions, Rollouts, bundles, presets and the update plugin are described
in [updates.md](updates.md). Warren decides eligibility, verifies every
artifact and bundle and commits; the update plugin only moves bytes, by
sha256 from other members (`warren-update/2`) and from https URLs under a
local fetch policy, and calls apply over the store API. It is the
default, replaceable by any program with a StoreAccess role that has
`apply: true`. The lockout guard and Warren upgrades through Distributions
are there too.

## Handshakes

The admission API opens with `POST /v1/admission/handshake`, which
upgrades the unix socket connection to an HTTP/2 session. The supervisor
API opens with `POST /v1/supervisor/handshake` in plain HTTP; the
answer carries a session id in `X-Warren-Supervisor-Session`, which every
later request on that connection repeats. The link API has no
handshake: on `link.sock` the plugin reads `GET /v1/link/config`, holds `PUT
/v1/link/routes` open and hands over incoming channels with `POST
/v1/link/channels`; Warren dials through `dial.sock`. Between nodes the
first request inside a channel is `POST /v1/peer/open`.

## Further reading

Why the layers are cut this way is in [design.md](design.md); what they do
not cover yet is in [architecture.md](architecture.md#not-done-yet).
