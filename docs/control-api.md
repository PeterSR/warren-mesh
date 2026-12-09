# Control API (`/v1/control`)

The API as OpenAPI: [control.yaml](openapi/control.yaml). A body with a
field this API does not list is refused with `400 bad-request`.

The control API is how the local operator, and the `warren` command, reads and
changes a node. It is HTTP/1.1 with JSON bodies on `control.sock`, in the
runtime directory of one mesh (`$XDG_RUNTIME_DIR/warren/<mesh>/control.sock`,
mode 0600).

Whoever can open that socket is the operator. There is no other check: all
processes of the user can open it. The socket is local only. There is no
remote control API: a change to another node is a signed request that this
node sends for the operator (the `node` field, `--node` on the command line),
and the other node decides by its own committed NodePolicy.

Errors are a status, a JSON body and the code in `X-Warren-Error`:

```
HTTP/1.1 409 Conflict
{"error": "conflict", "detail": "this node is already in mesh jmvrog2qyvqdjlkr2y2pk2dobzvvxdmf"}
```

| Status | Code | When |
|---|---|---|
| 400 | `bad-request` | a bad body, value or object. Also an object set the node cannot check: a failure to read its own committed state while checking the set is reported here too |
| 403 | `refused` | join refused |
| 403 | `not-recipient` | `secrets/reveal` for a Secret not sealed to this node |
| 404 | `no-target` | no such object or member |
| 409 | `conflict` | the request does not fit the node's state. Also any failure of a change that has no code of its own, an internal store failure (disk or database error) included |
| 409 | `link-choice` | `invites` without a `link` and not exactly one link that is up and has an address; the detail names the candidates |
| 409 | `not-ready` | `burrow-proof` while this node is not an active member or has staged objects |
| 409, 500 | `invite-unavailable` | `burrow-invite` cannot issue or keep the invite |
| 413 | `too-large` | a body over its limit |
| 500 | `internal`, `unavailable` | the node failed to read or write its own state, in the few endpoints that report it this way: peer labels, clock reset, and `gc` (`unavailable`) |
| 502 | `offline` | `manage/*`: no channel to the member |
| 507 | `conflict` | the store is full: the change would pass its limits |

Do not rely on the status alone to tell the operator's mistake from the
node's failure. Today a change that fails inside the node (for example a disk
or database error while committing, or while reading committed state to check
an object set) is reported as `409 conflict` or `400 bad-request`, not as
`500`. Typed refusals that map such a failure to `500 internal` are planned;
until then read `detail` and the node's log. A `409` or `400` with a `detail`
that names an I/O or database error means the node failed, and the same
request may succeed once the node is healthy.

`GET /v1/control/objects` has the same caveat in the other direction: any
error of the read, a store read error included, comes back as `404
no-target`. A `404` there with a `detail` that names an I/O or database error
means the node failed, not that the member or object is missing.

`manage/status` and `manage/logs` pass the member's own refusal on unchanged
(`403 not-granted`, `503 not-available`, `429 too-many-follows`, ...).

A request that arrives while the daemon is shutting down gets `503
not-available` with detail `shutting down`.

## What a node runs: objects

A node's state is its committed objects, each signed by the node's own key:

| Kind | What it does on the node |
|---|---|
| `Program` | a process the supervisor runs; `spec.enabled: false` stops it |
| `ExternalProgram` | a program something else runs; it only gets a directory and roles |
| `Service` | gives its program `service.sock`, `to/` and streams |
| `Link` | gives its program `link.sock` (the plugin serves `dial.sock`) |
| `Admission` | gives its program `admission.sock` |
| `Supervisor` | names an ExternalProgram as an independent supervisor (`supervisor:<name>` role) |
| `StoreAccess` | gives its program `store.sock` with a grant ([store-api.md](store-api.md)) |
| `Child` | a sandbox's directory of sockets ([service-api.md](service-api.md#children)) |
| `Node` | `logLevel`, `labels`, `trust.keys` |
| `NodePolicy` | who may change this node from outside (`accept`), `listen`, `relay` |

Mesh-scoped objects this node creates go through the same calls: `apply`
publishes a `ServiceName`, `Distribution` or `Rollout`, `delete` removes one
(and a `Secret`), and `secret create` makes a `Secret`
([updates.md](updates.md), [secrets.md](secrets.md)). `mesh endorse` signs
`Endorsement` objects.

The reconciler makes them true: it creates `programs/<program>/` with the role
sockets and one instance directory (`i1/`, where a service listens on
`in.sock`), and gives the supervisor the set of Programs to run. Each program
gets `WARREN_PROGRAM_DIR` and `WARREN_INSTANCE`.

Manifests are YAML, one document per object:

```yaml
kind: Program
metadata: {name: bench}
spec: {path: /usr/local/bin/warren-bench, args: [serve]}
---
kind: Service
metadata: {name: bench, labels: {app: bench}}
spec: {program: bench, protocols: [bench/1], allow: ["bench@*"]}
```

`warren apply -f file.yaml` sends them to `POST /v1/control/apply`. The command
expands two shorthands first: a Service with `path` (and `args`, `env`,
`workdir`) in its spec stands for a Program of the same name plus the Service,
and `warren node add <binary>` applies `<binary>.warren.yaml` (without `.exe`)
with that binary as the path of Programs that name none. A path must be an executable binary: a file that starts with `#!` is refused
(use the interpreter as the path and the script as an argument, for example
`path: /usr/bin/python3, args: [app.py]`), see
[architecture.md](architecture.md#services-and-streams). Objects that
already exist are changed only when this side wrote them (`local` in the
object list below), and then keep what the node changed; the rule and its
limits are in [architecture.md](architecture.md#supervision).

A node that is in no mesh yet keeps applied objects **staged**: unsigned, in
its own store. They drive sockets and programs like committed ones (a node
needs its link plugin before it can join) and are committed right after
`mesh init` or `mesh join`.

## Endpoints

| Call | Command | What |
|---|---|---|
| `GET /v1/control/status` | `warren status` | state, peers with clock offsets, links, routes, programs, generation, staged count, `staleBy` |
| `POST /v1/control/init` | `warren mesh init [--node n]` | start a mesh; the genesis endorsement's uid is the mesh id |
| `POST /v1/control/invites` | `warren mesh invite` | a one-time code bound to this node's key and the mesh |
| `POST /v1/control/burrow-invite` | `warren node burrow` | issue or check the private invite for a retryable attempt |
| `POST /v1/control/burrow-proof` | `warren node install` (run by `warren node burrow`) | sign a burrow run's nonce with this node's key, once the install is committed |
| `GET /v1/control/manage/status` | `warren status --node` | read a member's status through an authenticated peer channel |
| `GET /v1/control/manage/logs` | `warren logs --node` | stream a member's logs through an authenticated peer channel |
| `POST /v1/control/join` | `warren mesh join [--join-file file]` | join with a code, or through admission plugins |
| `POST /v1/control/leave` | `warren mesh leave` | sign the Leave, wait for a peer to acknowledge it, then wipe |
| `GET /v1/control/members` | `warren members` | keys with a membership path |
| `GET /v1/control/peers` | `warren peers` | other members, local labels, clocks |
| `PUT /v1/control/peers/{key}/labels` | `warren peers label <node> k=v...` | this node's own labels for a key |
| `POST /v1/control/clock/reset` | `warren node clock reset` | set the clock floor to the wall time |
| `GET /v1/control/objects` | `warren get [kind [name]] [--node n] [-o wide\|json\|yaml\|name\|manifest]` | committed objects, each with `local` when this node's operator applied it; `--node "*"` every stored version; `-o manifest` prints them as `apply -f` takes them back |
| `POST /v1/control/apply` | `warren apply -f f [--node n]`, `warren node add <binary>` | commit objects, or request them on another node |
| `POST /v1/control/delete` | `warren delete <kind> <name>`, `-f f`, `--by <key>`, each with `[--node n]`; `warren delete Distribution <name> --orphan` | tombstones; `by` deletes all a key deployed; `orphan` keeps what a Distribution owns |
| `POST /v1/control/endorse` | `warren mesh endorse <node> <claim> [revoke]` | endorse (or revoke) a label or ServiceName claim of a member |
| `POST /v1/control/rollout/skip` | `warren mesh rollout skip <rollout> <node>` | let a Rollout continue past a node whose health evidence is missing |
| `POST /v1/control/gc` | `warren node gc` | collect unreferenced bundles and artifacts now |
| `POST /v1/control/enabled` | `warren stop <program>`, `warren start <program>`, with `[--node n]` | change only `spec.enabled` |
| `POST /v1/control/secrets` | `warren secret create <name> ...` | create or change one of this node's Secrets ([secrets.md](secrets.md)) |
| `POST /v1/control/secrets/reveal` | `warren secret reveal <name> [value] [--from n]` | decrypt a Secret this node created or was sealed |

### Commands that read and edit objects

Verbs take a resource, by name, singular, plural or short name, and then a
name (or `kind/name` in one word). `warren api-resources` lists every
resource, its short names, whether it is a kind or a view, and the verbs it
takes; a verb a resource does not take is refused ("members does not support
edit").

- `get <kind> [name]` lists objects. `peers` and `members` are views of what
  this node sees, not objects: they take `get` and `describe` only.
- `describe <kind> <name>` summarises one object: its signer, the kind's
  columns (wide ones too), a Program's state, the objects that name it, and
  the rest of its spec. `describe peer <name>` shows every field reported
  for a peer or member, found by name or key.
- `edit <kind> <name>` opens the object's manifest (what `get -o manifest`
  prints) in `$WARREN_EDITOR`, `$VISUAL` or `$EDITOR` (else `vi`) and applies
  what is saved. It needs a terminal. An unchanged file changes nothing. A
  refused change opens the editor again with the reason as a comment at the
  top. The text must parse back to exactly the stored object before the
  editor opens, or edit refuses. The control API takes no version
  precondition for a change to this node, so edit reads the object's digest
  again just before the apply and refuses if it changed; a change that lands
  between that read and the node's commit is overwritten. When the edit ends
  without applying text the user changed, the private file is kept and its
  path printed.
- `logs`, `stop` and `start` act on the resources marked runnable (only
  Program). A bare name is looked for in every runnable kind: one match acts,
  several are refused with their `kind/name`, and `kind/name` picks one.

### Output of the `warren` command

The JSON in this document is what the API answers. The `warren` command shows
it for people, as text, unless you ask for another form with `-o` (or
`--output`). Text is the default every time, whether or not standard output
is a terminal, so a script that reads the answer passes `-o json`.

| `-o` | What it prints |
|---|---|
| `text` | the default: key and value lines and tables (upper case headers, aligned columns, ages such as `12s`, `5m`, `3h`, `2d`, `<none>` for an empty value), or one line saying what happened |
| `wide` | the text with more columns |
| `json` | the API's answer, indented |
| `yaml` | the whole answer as YAML, exactly what `json` says (for `get`: the objects with their signer, seq, generation and flags), numbers as received |
| `name` | one `kind/name` per line (lower case kind), where that makes sense (`members`, `peers`, `get`, changes, `node gc`, `mesh init`, `mesh join`, `peers label`, `mesh endorse`, `mesh rollout skip`) |
| `manifest` | `get` only: one YAML document per object, as `apply -f` takes them |

`--no-headers` leaves the column headers out of a table, and is refused where there is none. `-o name` on a change lists only the objects that took effect (committed, staged or dropped), and a change with an object that was not made (not accepted, stale base, held, rolled back; a dropped unreadable staged object counts as made) exits 1 in every mode after showing the answer. A mode a command does
not take is refused before the command calls the node, so nothing changes
when it is refused. Text from other nodes (names, labels, reasons) is cleaned
of what a terminal would act on in every form, and a cell is always one line.
`warren get` takes a kind by its plural, singular or short name, in any case
(`programs`, `program`, `Program`, `prog`), and shows a table of the common
columns and the kind's own:

```
$ warren get programs
NAME    NODE     GENERATION   AGE   PATH                          ENABLED
bench   laptop   7            2d    /usr/local/bin/warren-bench   yes
```

`-o yaml` says what `-o json` says, with every number written as it was received (never rounded or in exponent form): text that a terminal would act on is written as an escaped, double quoted scalar, and a document that would not read back as the same value is refused with an error instead of printed.

`warren status` shows:

```
NODE:        laptop
MESH:        jmvrog2qyvqdjlkr2y2pk2dobzvvxdmf
STATE:       active
MEMBERS:     3
GENERATION:  42
SUPERVISOR:  systemd

LINKS
NAME   PROGRAM           UP    ADDRESS
tcp    warren-link-tcp   yes   10.0.0.1:7000

PEERS
NAME    ACTIVE   UP    CLOCK   LAST SEEN
agent   yes      yes   ok      12s
```

followed by PROGRAMS, SECRETS and GUARDS tables when there is something to
list.

`-o name` writes `kind/name` with the kind in lower case singular (`program/bench`,
`peer/agent`, `bundle/sha256:...`). Every verb that takes an object
(`get`, `describe`, `edit`, `delete`) takes `kind/name` as well as `<kind> <name>`, and `delete`
takes several `kind/name` words, so
`warren get programs -o name | xargs -r warren delete` works (`-r` so an empty list runs nothing). `member/` and `peer/` are views
and go back into `describe` only (`get peers` takes no name); `mesh/`, `bundle/` and `artifact/` are
names for reading, and are refused as kinds. An unknown kind is refused before the call. `get` shows `GENERATION`
(the `generation` of the object list, left out for a request and a staged
object); `-o wide` adds `SEQ`, the signer's sequence number. A text value that
a table would change (several lines, padding) is shown by its size in
`secret reveal`; `-o json` has it whole.

### Changes

`apply`, `delete` and `enabled` answer `200` with what each object came to:

```
{"changes": [{"kind": "Program", "name": "bench", "outcome": "committed",
              "digest": "sha256:...", "generation": 8}]}
```

On this node every object is validated before anything changes, and each then
commits as one generation (`delete` with `by` is a single generation). Objects
are handled in order: ExternalPrograms, Programs, Services, Children, Node,
plugin roles, NodePolicy last; deletes in reverse.

With `node`, this node signs one request per object, based on the other node's
committed version, sends them in that order and waits for each decision. The
`outcome` is then the other node's: `committed`, or why not (`not-accepted`,
`stale-base`, `held`, `waiting-for-signer`, and so on). A change to a plugin
role or NodePolicy commits under the lockout guard: the answer waits until
this node's Warren confirmed it over a fresh pipe or the guard rolled it back,
and says which in `guard`. When a change ends early the
answer has `stopped` with the reason, and the changes listed before it stand;
the `warren` command shows them and exits 1. A `stale-base` needs a new
change after reading the object again.

### Status

- `state`: `no-mesh`, `active`, `leaving` (the Leave waits for an
  acknowledgement), `left` (this key is known to have left; `mesh leave` wipes),
  `clock-ahead` (nothing is signed until the wall clock passes the clock floor
  or `node clock reset`), `not-member`, `failed`.
- `peers[].offset` is the peer's clock minus this node's, measured during
  sync; `clock` is `warning` from 2 s and `error` from 30 s. Diagnostics only.
- `programs[].state` is what the supervisor reports (`starting`, `running`,
  `stopped`, `failed`), or `pending`, `waiting-artifact`, `external`.
- `staleBy` lists committed objects whose deploying key the committed
  NodePolicy no longer accepts. Revoking a key never stops what it deployed:
  `warren delete --by <key>` does.
- `routes[].status` is `up`, `no warren`, `not member`, `self`, `lost`,
  `link down` or an empty string. `up` records that at the last check the
  route led to a member this node had a session with. That session may have
  been carried by another route. See [Links and routes](architecture.md#links-and-routes).
- `secrets` lists every Program `secrets` entry and what this node delivers
  for it: `delivered`, `kept` (an epoch received before the creator lost
  membership or acceptance; it stays until the entry or Program goes or
  `delete --by <creator>` runs), `unavailable` with the reason, `refused`,
  `undecryptable` or `write-failed` (retried with backoff). Values never
  appear here.
- `guards` lists the open lockout guards: remote changes waiting to become
  ready or for their principal's confirmation.
- `nameConflicts` lists names more than one active member holds; they match
  nothing until one of the holders leaves.
- `stateRegressed` counts own versions this node did not know and had to
  override (a restored backup).
- `store` is the store's use: `bytes` of `limit`, `versions`, `parked`.

The node also publishes this about itself as signed Status objects that sync
to every member: `Status/<node>/program.<name>` (at most once per 10 s per
program; tombstoned once the program is deleted, also when that happened
across a restart) and `Status/<node>/node.summary` (platform, version, links,
generation, the accept rules and the stale-by list).

### Leave

`mesh leave` freezes publishing, signs the node's Leave and sends it to peers until
one answers that it stored the Leave durably. Then the programs are stopped,
the key, database and journal are removed, and Warren ends; its supervisor
starts it again with a new key and no mesh. Without an acknowledgement the
answer is `409` and nothing is wiped: calling again, or a restart, sends the
same signed bytes. A node that is the only active member cannot leave (nobody
could acknowledge it) and is left untouched.
