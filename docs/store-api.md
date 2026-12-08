# The store API

A program with a committed `plugin.warren/v1` StoreAccess role connects to
`$WARREN_PROGRAM_DIR/store.sock` and sends HTTP/1.1. Warren associates the
socket with the role's uid and checks the current grant for every operation.
Requests use JSON and errors carry `X-Warren-Error`. The OpenAPI document,
[store.yaml](openapi/store.yaml), describes the request and response shapes.
The Go client is [sdk/go/store](../sdk/go/store). An unknown path is `404 unknown`.

```yaml
apiVersion: plugin.warren/v1
kind: StoreAccess
metadata: {name: runner}
spec:
  program: runner
  read: [Child, ServiceName, Status]
  write: [Status]
  children: true
  keys: true
  secrets: true
```

## Read and watch

`GET /v1/store/objects?kind=&scope=&name=&since=` returns a snapshot of the
listed kinds the role can read. The `kind` and full key `scope` filters
further narrow that grant, as does `name=<exact object name>`, which may be
repeated up to 8 times (an object is kept if its name is any of them; more
than 8, or a name that is empty, over 128 bytes or has a character outside
`a-z0-9.-`, is `400 bad-request`). The sorted names are part of the cursor's
version, so a cursor from one filter is not taken for another's. A watch
with a name filter answers only when a matching object changes; Warren
still rescans on every store change, the saving is in answers and client
work. The view includes live, valid mesh wishes and facts, and this node's committed objects. A request to change an object,
another node's committed workload, a tombstone, and a staged object are
outside the view.

The response has an opaque `version`, a `reset` flag, and an `objects` array
whose entries contain `object`, `digest`, `signer`, and `seq`. With
`reset: true`, replace the previous view with that array. With `reset: false`,
keep it. Supply the returned version as `since` to resume the same view.
A stale or unknown version gets a fresh snapshot, which also removes objects
that have left the view.

`GET /v1/store/watch` accepts the same filters and cursor. It waits up to 25
seconds for the visible snapshot to change. A change to an object outside
the view leaves the cursor unchanged. Revoking the role ends an outstanding
watch and denies access through connections using its old uid.

## Who am I

`GET /v1/store/self` answers
`{"mesh":"<32-character mesh id>","node":"ed25519:<...>","program":"<name>","state":"active"}`
for any committed role. The mesh id is the mesh's global id, never the local
install name. `state` is `leaving` once the node has begun to leave.

## Derived keys

A role with `keys: true` may ask for a key derived from the node key.
`POST /v1/store/keys/derive` takes `{"purpose":"wireguard"}` (1 to 64 bytes
of `[a-z0-9.-]`, starting with a letter) and answers
`{"purpose":"wireguard","key":"<base64url, no padding, 32 bytes>"}`. The key
is HKDF-SHA256 over the node key's ed25519 seed (salt
`warren-program-key/v1`; info the length-prefixed mesh id, program name and
purpose), so it differs by mesh, program and purpose, and is the same every
time: nothing is stored, and a reinstall, a reboot or a database rollback
keeps it. Renaming a Program changes its keys. The program is the one behind
the socket, never a request value; that separates sockets, not processes, as
any process of the user can connect to any `store.sock`. Warren never returns
the node key or anything it can be recovered from, and never logs a derived
key. A role without `keys: true` is `403 refused`; `503 not-available` means
no node key is loaded. The Go client has `Self` and `DeriveKey`.
The WireGuard link (`warren-link-wireguard-netstack`) is the first user: it
derives its private key with purpose `wireguard` (clamped as Curve25519
requires), reads and watches Statuses named `x.wireguard-netstack.endpoint`
with the `name` filter, and writes that one Status of its own. Its StoreAccess
role is `read: [Status]`, `write: [Status]`, `keys: true`.

## Secrets of its own

A role with `secrets: true` may keep random key material that Warren stores
with its durability (journal, fsync, snapshots) instead of a plain file.

- `PUT /v1/store/secrets/<name>` takes `{"values":{"<value>":"<base64url>"}}`:
  value names as in [secrets.md](secrets.md), at most 16 values and 64 KiB of
  raw bytes in all (more, or a Secret that would not fit the 256 KiB object
  limit, is `400 bad-request`). `<name>` is lower case letters and digits
  only, no hyphen, else `400 bad-request`. Warren creates or replaces the
  Secret `x-<program>-<name>`, which must be a DNS label of at most 63 bytes
  (else `400 bad-request`), under a new epoch, and answers `{"name","epoch"}`. It has
  scope this node, `nodes` this node alone, `programs` the program behind the
  socket, and the annotation `warren/by: local:<program>`.
- `GET /v1/store/secrets/<name>` answers `{"epoch","values"}`, for a Secret
  of the program's own only; any other is `404 no-target`.
- `DELETE /v1/store/secrets/<name>` tombstones it.

Because `<name>` has no hyphen, the last hyphen of `x-<program>-<name>` is the
separator and the name is one to one: program `a` with `bc` is `x-a-bc`, and
program `a-b` with `c` is `x-a-b-c`; two programs never share a Secret. A Secret
of that name without the annotation (an operator can make the name) is
`403 refused` on `PUT` and `DELETE` and nothing changes, and `404 no-target` on
`GET`, so a program can tell that the name is taken only by the `403`. An
operator cannot widen a program-made Secret's `nodes` or `programs` (it is
refused); revealing it, replacing its values and deleting it work as for any
Secret. A role without `secrets: true` is `403 refused`.

The Secret syncs like any other, as ciphertext only: it is a mesh-wide
object on every member and counts against this node's per-signer quota (2000
live versions and 8 MiB), and every `PUT` makes a version. It is sealed to this
node's key, so a node that is given a new key cannot open it, and a database
rollback or a snapshot restore brings back the older epoch. Warren
tombstones the Secrets of a Program that is gone (no Program or
ExternalProgram of that name, committed or staged) when its next sweep runs; a
Program of that name added again before then finds the Secret and may read and
replace it. The Secret is left out of
this node's Leave inventory, so it lapses when the node leaves. While the node
is leaving, `PUT`, `DELETE` and `GET` are all refused. The Go client has
`PutSecret`, `GetSecret` and `DeleteSecret`.

## While the node is leaving

From the moment the node has begun to leave (its departure is set) until
Warren wipes the mesh and stops its programs, every read keeps answering
from the node's own view: `objects`, `watch`, `self` (with `state:
"leaving"`), `keys/derive` and `GET /v1/store/artifacts/...`. Every write
is `403 refused`: Status and Child writes, `apply`, the artifact upload and
the Secret `PUT` and `DELETE`. So is the Secret `GET`: Secret values are not
served while leaving.
A link plugin that restarts in that window can rebuild its peers and routes,
so the Leave gets out. After a restored backup taken after the Leave (the
node's key has left and there is no departure) everything is `403 refused`.

## Publish Status

`PUT /v1/store/objects` takes a `warren/v1` Status manifest. The grant
must contain `write: [Status]`. Its scope may be left out; only this node's
key is accepted. Its name must be `x.<program>.<name>[.<uid>]`, where
`<program>` is the program behind the socket. Anything else is
`403 refused`.

```json
{"apiVersion":"warren/v1","kind":"Status","metadata":{"name":"x.runner.ready"},"body":{"state":"ready"}}
```

Warren computes the uid and signs the Status. The endpoint accepts only Status.
A program cannot delete its Statuses; Warren tombstones them once the node
has no Program or ExternalProgram of that name any more, committed or
staged.

## Manage children

A role with `children: true` may create, update and delete local Child
objects. `PUT /v1/store/children/<name>` takes `{"spec":{...}}` with the
Child's `services` and `reach`. `DELETE` on the same path takes no body.
Changes are attributed to `local:<program>`, and a program may change or
delete only the Children it created (`403 refused` otherwise; deleting a Child
that does not exist is `404 no-target`). The runner can mount
`children/<name>/` read-only and bind its `serve/` directory read-write
inside the sandbox. See the [service API](service-api.md#children).

## Apply Distributions and move artifacts

These need `apply: true`. They are what the update plugin uses
([updates.md](updates.md)).

`POST /v1/store/apply` takes `{"distribution":"sha256:..."}`, the digest of a
Distribution version. Warren reconciles every Distribution that concerns
this node now (unless nothing changed since its last reconcile: no change to
the store, local or received from a peer, and no artifact uploaded; its loop
picks up anything else within seconds, and every 20 s it ignores the "nothing
changed" check and reconciles in full, so a change the check does not see is
late by at most that long) and answers with its decision about that version (`state`,
`detail`, `conflicts`, `generation`) and with `artifacts`: everything the
node still needs, each with its `sha256`, a file `name` and, when a bundle
names them, `urls`. An unknown digest is `404 no-target`.

`GET /v1/store/artifacts/sha256:<hex>` streams an artifact from the node's
content-addressed store (`HEAD` says whether it is there). Whoever receives
the bytes verifies the hash. The store is shared by every mesh on the
machine, so only an artifact this node's mesh names is answered: one its
refs list (committed Programs, applied bundles and what they name, the
pinned predecessor's Programs, the seed's binaries and those of an open
supervisor switch), one a Program it requested on another node names, and the
bundles of its own Distributions with what those bundles name. Any other
digest is `404 no-target`, the same answer as for one that is not stored,
so the answer never tells whether another mesh holds it. This does not hide
an artifact from a member that the node's NodePolicy trusts to commit
Programs or apply Distributions on it: if that member knows another mesh's
exact sha256 and names it, the node treats it as present, which tells the
member the machine holds it, and serves it to the member's mesh. Warren
never shares between meshes on its own; sharing on purpose belongs to a
separate service. An artifact stored
but not named yet (a bundle fetched for a Distribution not applied yet) is
answered once it is named.

`PUT /v1/store/artifacts/sha256:<hex>` uploads an artifact the node needs;
the body is the bytes, at most 1 GiB. Warren hashes them as it writes them to
a private temporary file and publishes them only when they match (`400
mismatch` otherwise, and nothing is kept). An artifact the node does not need
is `409 not-wanted`.
