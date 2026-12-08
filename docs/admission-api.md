# Admission API

The API as OpenAPI: [admission.yaml](openapi/admission.yaml). A body with a field this API does not list is ignored (plugins are deployed at different versions); the fields it does list are still validated.

An **admission plugin** answers one question, once per new node: should this
key become a member with this name? It is asked only for keys Warren does not
know. Implemented by `internal/admission` (Warren's side) and
[sdk/go/admission](../sdk/go/admission) (the plugin's side); `warren-tailscale` is the
plugin that ships.

## Socket and session

`admission.sock` in the program's directory (`$WARREN_PROGRAM_DIR`), for a
Program or ExternalProgram that an `Admission` object names (one Admission
per program). The Admission's `config` arrives at the handshake and its
`timeout` bounds each check. The plugin connects, upgrades to HTTP/2 with the
plugin as client, and the session lives as long as the connection. A new
handshake replaces an older session of the same program. Errors:
`400 bad-request`, `413 too-large` (a body over 64 KiB), `426 unsupported`
(no common version).

### `POST /v1/admission/handshake`

```
POST /v1/admission/handshake HTTP/1.1
Connection: Upgrade
Upgrade: h2c-warren
Content-Type: application/json

{"software_version": "0.1.0", "versions": [1]}

HTTP/1.1 101 Switching Protocols
X-Warren-Admission-Session: a2
X-Warren-Node: laptop
X-Warren-Node-Key: ed25519:...
X-Warren-Admission-Config: eyJ0YWciOiJ0YWc6d2FycmVuIn0
```

`X-Warren-Admission-Config`, when the Admission object has a `config`, is
that JSON, base64url without padding. `versions` is required (1 to 16
positive integers); `software_version` is optional (at most 64 bytes).
`426 unsupported` when `1` is not listed. The body is checked before the
`Upgrade` header.

### `GET /v1/admission/checks?wait=<seconds>`

```
→ 200 {"checks": [{
  "id": "c4",
  "direction": "in",
  "claim": "server",
  "key": "ed25519:...",
  "route": {"component": "tailscale", "name": "", "address": "100.64.0.11:51234"},
  "code": "valid"
}]}
```

- `direction`: `in` (a node asks to join this mesh) or `out` (this node is
  joining and judges the node it contacted).
- `claim`: for `in`, the name the joiner asked for. For `out`, the route's
  name hint; it is empty when the joiner dialed an address from an invite.
- `wait` is at most 60 s (a larger value counts as 60); without `wait` the
  answer is immediate, and an empty list means the wait ran out.
- `route`: present only when the channel came through a Link filled by the
  plugin's own program (a Tailscale plugin judges Tailscale routes only); its
  field `component` names that program. For `in`, `address` is where the
  channel came from on the link's network and `name` is empty; for `out`,
  they are the route that was dialed.
- `code`: `valid` when the joiner presented a valid invite of this node,
  `none` otherwise; for `out`, `valid` when the contacted key matches the
  invite the joiner holds.

### `POST /v1/admission/checks/{id}/verdict`

```
{"verdict": "accept", "node": "server", "detail": "tag:warren"}
{"verdict": "reject", "error": "untrusted", "detail": "not tagged tag:warren"}
{"verdict": "pass"}
→ 204
```

A check still unanswered after the Admission's `timeout` (default 10 s, at
most 60 s) counts as a `reject` with error `timeout`: a silent plugin does not
let a join through, and nothing overrides a reject (a verdict that is ready at
that moment wins over the timeout). An `accept` for a route that is not the
plugin's own counts as `pass`. An unknown check id (also one already answered
or timed out) gets `404 no-target`; any other verdict word gets
`400 bad-request`. `node` and `error` are at most 64 bytes, `detail` at most
1024. `node` in an
`accept` is the name the plugin vouches for. If the plugin's session ends, its
open checks count as `pass`.

## Warren's rule

Built in: a valid invite code is an `accept` with the invite's node name.
Then over all verdicts: any `reject` refuses; otherwise at least one `accept`
admits; two accepts with different names refuse. No accept: refused. There is
no default. A valid invite code does not override a `reject`.

The joining node applies a shorter version to the node it reached: any
`reject` refuses, and at least one `accept` is needed (names are not compared).
With an invite, the built-in `accept` is given when the key reached is the
inviter's key.

## The Tailscale plugin

`warren-tailscale` judges only routes of its own program (everything else is
`pass`). It asks tailscaled who owns the route's address. It rejects when the
machine does not carry the tag, or when the claimed name is not the machine's
tailnet name, and otherwise accepts with the machine's name. An `out` check
with no claim (the joiner dialed an address from an invite) is judged by the
tag alone. The default tag is `tag:warren`; the Link's shared `tag` changes it.
So with Tailscale a node's name is its tailnet machine name, and `--node` on
`mesh invite`, `mesh join`, `node install` or `node burrow` must equal it. What the tailnet needs
and how to turn the plugin on and join through it is in
[install.md](install.md#tailscale).
