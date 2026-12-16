# Distributions, bundles and the update plugin

How software reaches the nodes of a mesh. A node runs what it has committed; a Distribution is a
signed wish of its creator that every node it selects turns into committed
objects of its own. The update plugin moves the bytes; Warren decides and
verifies.

Changes to plugin roles and NodePolicy, from a Distribution or a request,
commit under the lockout guard ([lockout guard](#the-lockout-guard)); Rollouts
open waves of nodes one at a time ([Rollouts](#rollouts)); a core preset is a
Warren upgrade ([Warren upgrades](#warren-upgrades)).

## Bundles

A bundle (format 1) is a flat tar.gz with `warren.yaml` at its root. The first
document of `warren.yaml` is the header; the documents after it, and those of
any `warren.<anything>.yaml` beside it, are the objects the bundle carries:

```yaml
kind: Bundle
format: 1
name: bench
version: 1.2.0
platform: linux/amd64          # or platforms: [linux/amd64, linux/arm64]
artifacts:                     # files outside the tarball, by hash
  - {name: helper, platform: linux/amd64, sha256: <hex>, urls: ["https://example.org/helper"]}
---
apiVersion: warren/v1
kind: Program
metadata: {name: bench}
spec: {path: bin/bench, args: [serve]}
```

- Objects are the kinds a Distribution may carry (Program, ExternalProgram,
  Service, Child, Link, Admission, Supervisor, StoreAccess), without scope,
  created, uid, owners or `warren/` annotations, and without unknown fields.
  No identity appears twice.
- A Program's relative `path` must be a regular file of the bundle; on the
  node it is rewritten into the extracted directory, and `workdir` defaults
  to that directory. A Program may instead name an `artifact: sha256:<hex>`.
- `core` and `supervisor` name artifacts of the header. A bundle with `core`
  is a Warren upgrade ([below](#warren-upgrades)); below the running version
  it is refused as a `downgrade`. The `supervisor` entry is ignored (in-place
  supervisor updates are postponed).
- In a Distribution the header's name, version and platform must match the
  Distribution's name, `version` (when set) and the node's platform.

`warren bundle <dir> --out bench.tar.gz` builds a bundle from a directory with
fixed times and owners (the same files give the same hash), checks it, adds
it to the local artifact store and prints its sha256.

### Extraction

The bundle is hashed before any byte is parsed, then read a second time while
it is hashed again. One containment rule covers tar entry names and the paths
manifests name: relative, `/` only, no empty, `.` or `..` components, at most
16 components of letters, digits, `.`, `_`, `-` and `+` (so no Unicode
normalisation aliases), no Windows device names or trailing dots. Only
regular files (and directory entries) are taken: symlinks, hard links,
devices, FIFOs and sparse entries are refused, as are duplicate names, names
that differ only by case, and a file that is the parent of another entry.
Limits: 1 GiB compressed, 1 GiB expanded (counted on the stream and in total
over the entry sizes), 10000 entries, 1 MiB of manifests. Files are written
into a private staging directory under `<state>/<mesh>/bundles/`, made with
`O_EXCL`, and the directory is renamed to `<sha256>/` only once everything
checked out. A refused bundle leaves nothing; staging left by a crash is
removed on the next attempt.

## Presets and trust

A preset is a bundle that is only a `warren.yaml`, always signed with
minisign (a detached `warren.yaml.minisig`; inside a tarball the two are the
only files allowed). Its artifacts carry a sha256 each. A signature is
accepted from:

- the release keys built into a release's `warren` at link time (`warren
  preset keys` lists them; rotation: a release signed by key N trusts N and
  N+1, so binaries one release behind verify the next release when N+1
  signs alone; see [RELEASING.md](../RELEASING.md)),
- the keys in the committed Node's `trust.keys` (`ed25519:<base64url>`, the
  raw Ed25519 key of a minisign key),
- `--trust-key` (either form) where a command takes it.

The minisign key id is only a hint. After the signature, the header's name,
version and platform must match what was asked for. One verifier
(`bundle.VerifyPreset`) serves install, burrow and self-update.

```
warren preset keygen --out ~/.config/warren-dev/release.key
warren preset build --key ~/.config/warren-dev/release.key warren.yaml
warren preset verify --trust-key ed25519:... --name linux-exec --version 0.1.0 warren.yaml
```

## The artifact store

Binaries and bundles are content-addressed: `<lib>/sha256/<hex>/<name>`
(linux `~/.local/lib/warren`, override `WARREN_LIB_DIR`), shared by every
mesh on the machine and coordinated by `<lib>/lock`. A file is published only
when its bytes hash to its name, through a private temporary file and one
rename. Warren hashes an artifact again before it hands it to the supervisor;
a Program whose artifact is not there is `waiting-artifact`.

`warren artifact add <file>` adds a file and prints its sha256.

Sharing the store does not share artifacts between meshes: a node serves
its peers only what its own mesh names (its Programs, Programs it requested,
its own Distributions' bundles and what they name, applied and pinned
bundles, the seed's binaries and those of an open supervisor switch), and
answers any other digest as absent. The store is shared and deduplicated by
content, so one case remains: a member that the node's NodePolicy trusts to
commit Programs or apply Distributions on it, and that knows the exact sha256
of an artifact another mesh on the machine holds, can name that digest in a
Program or Distribution. The node then sees the artifact as present, so the
member learns that the machine holds it, and the node serves it to the
member's mesh. Warren never shares between meshes on its own, and a
NodePolicy that trusts a member is what allows this; sharing on purpose
belongs to a separate service.

A node serves a bundle only once it has applied it (as the current or a
pinned version), plus the bundles of its own Distributions. A node that
fetched a bundle but is in any state short of applied (such as `conflict`,
`held`, `waiting-for-signer`, or a core preset waiting for its core binary)
does not serve the bundle, because its mesh does not name it yet, and it does
not serve the artifacts it already fetched either. If the creator is offline,
those nodes cannot help their peers fetch them.

## Distributions

```yaml
apiVersion: warren/v1
kind: Distribution
metadata: {name: bench}
spec:
  nodes: [{keys: [ed25519:...]}, {endorsed: "label:role=web"}]
  version: 1.2.0
  bundles:
    linux/amd64: {sha256: <hex>, format: 1}
  # or objects: [ ... ] inline
  adopt: [{kind: Program, name: bench, base: sha256:...}]
```

`warren apply -f` publishes it (signed by this node, its creator);
`warren delete Distribution bench [--orphan]` removes it. On each node:

- **Selection.** `nodes` takes exact keys or endorsed claims (`member`,
  `ServiceName:<uid>`, `label:<k>=<v>` endorsed by the creator unless `by`
  says otherwise); `platform` only narrows.
- **Acceptance.** The creator must be accepted by the committed NodePolicy
  for `Distribution` and for every kind the version changes (plugin roles of
  referenced Programs included). A node's own Distributions need no grant.
  A creator that left the mesh but is still member-reachable keeps being
  evaluated for the versions its Leave lists, by its key against the
  committed NodePolicy; a guarded change from it waits (`waiting-for-signer`),
  since a guard needs a live principal.
- **Guard.** A generation from another key that changes Link, Admission,
  Supervisor, StoreAccess, NodePolicy, or a Program or ExternalProgram filling
  a plugin role, commits only while the creator has a direct channel to the
  node (else `waiting-for-signer`) and under the lockout guard; a guard that
  rolls back fences the version (`rolled-back`).
- **Expansion.** The exact signed version becomes creates, updates and
  tombstones in one generation attributed to the creator (`warren/by`,
  `warren/request: <Distribution digest>`, `metadata.owners`; Programs from a
  bundle carry `warren/bundle`). An owned object whose committed version
  differs only in `spec.enabled` keeps that value (a stop survives a version
  bump). Any other local edit, or an existing object the Distribution does
  not own, is a **conflict**, unless `adopt` names it with its current
  committed digest (one entry per node; the one matching this node's digest
  applies). A conflict aborts the whole generation. Acceptance is decided
  before conflicts are reported.
- **Order.** A version ordered at or below the last applied one of the same
  uid is `stale` and never applied, and the node refetches the identity from
  its peers (the newer version it applied is somewhere in the mesh);
  re-applying the applied digest does nothing. `rollout: required` applies
  only through a Rollout.
- **Removal.** Owned objects are tombstoned only by a Distribution tombstone
  without `warren/orphan`, by a version that no longer contains them, or by a
  version that neither selects the node nor lists its key when the applied
  one selected it by key; always only while the creator is still accepted.
  Losing selection any other way (a revoked claim) is `unmatched`: nothing
  changes.
- **Health.** Without a Rollout a version is healthy once every enabled
  Program it owns has run for 30 s; with one, once the Rollout's health check
  passed. The latest healthy version is pinned as the predecessor when the
  next one applies, with the committed versions it owned then, which a
  Rollout rollback restores.

Each node publishes `Status/<node>/distribution.<name>.<uid>` with `state`
(`applied`, `healthy`, `conflict`, `not-accepted`, `waiting-rollout`,
`waiting-for-signer`, `waiting-artifact`, `waiting-bundle`,
`insufficient-space` (retried with backoff), `extract-failed`, `unmatched`,
`removed`, `orphaned`,
`stale`, `unknown-field`, `refused`, `held`, `no-bundle`, `downgrade`,
`core-unavailable`, `self-update`, `rolled-back`, `failed`), `subject` (the
Distribution digest) and `detail` (the conflicting identities, the reason).
A node publishes nothing about a Distribution whose creator its NodePolicy
does not accept (`Distribution` or `*`) when nothing of it was applied there:
otherwise any member could make the node sign one Status per Distribution it
publishes and fill the node's own version quota. The store API's apply still
answers `not-accepted` for it. A Status is tombstoned once the Distribution
is gone (a `removed` or `orphaned` one stays while the Distribution's
tombstone does), once its identity has a new uid, or once its creator is no
longer accepted and nothing of it is applied.

## The lockout guard

A remote principal (a request's signer, a Distribution's creator) that
changes Link, Admission, Supervisor, StoreAccess, NodePolicy, or a Program or
ExternalProgram filling a plugin role in the current or the new generation,
could lock itself out of the node. Such a generation:

1. commits only while the principal has a direct peer channel to the node
   (else the request is `waiting-for-signer`, retried when the principal
   connects), with a guard record in the same journal entry, and retains the
   versions it replaced;
2. must become **ready** within 60 s: the reconciler applied the generation,
   no role or object of it failed, every Link it touches is up, every managed
   Program filling a role it touches runs its new spec. A Program the
   generation stopped or deleted must instead have no process left, because
   its Link still carries sessions until then. A stop, or the old process
   of an edited plugin without `replace` (it is stopped before the new spec starts), that
   drains past the 60 s (a Program's `stopTimeout` may be up to 10 minutes, a
   deleted one gets 20 s) rolls back with `ready deadline passed: <program>
   still stopping` (`old spec still stopping` for an edit), and the rollback
   starts the Program again;
3. at ready the node closes its peer channels to the principal (service
   streams stay), and the side that dialled redials at once;
4. must then be **confirmed** within 120 s (or the request's
   `warren/guard: <duration>`, at most 30 minutes; a Distribution takes it from
   its own annotation, and a bad value is `not-accepted`) by the principal over a
   pipe whose session was opened after ready (`POST /v1/peer/guard/confirm`
   with the guard's id and attempt). The principal's Warren does this on its
   own: on every new session it lists its guards (`GET /v1/peer/guards`) and
   confirms the ready ones whose request or Distribution it signed. A confirm
   counts only while the committed NodePolicy still lets the principal change
   everything the guard changed: a change that takes away the principal's own
   grant is rolled back.

A missed deadline, a refused confirm, or a restart with the guard open (the
deadlines run on the monotonic clock, so a wall clock step changes nothing)
rolls back: Warren signs inverse changes for every identity still at the
guarded digest (tombstones for created ones, the earlier versions with their
owners for the rest), restores the applied Distribution records, fences a
Distribution's version, and publishes `Status/<node>/node.lockout-guard` with
`rolled-back`. Local changes made meanwhile are left out. While a guard is
open, other remote commits are `held` (reason `guard`); local commits
(a node's own Distributions included) and revocations go on. When a guard closes, held requests are taken in order of receipt, with a NodePolicy request from a key granted `*` by an exact-key rule first and the principal whose guard just rolled back behind the others, so a peer that never confirms cannot keep the node held. Remote log follows are capped at four per caller.

Fairness limits of that ordering, accepted: a principal with many queued
guarded requests (or several keys matched by one claim rule) can still take
every guard slot other principals do not queue for; this is bounded by the
request intake limit, the 24 hour request expiry and the 30 minute guard
window. The NodePolicy request of a key granted `*` by an exact-key rule always
goes first. The rollback penalty is held in memory only: a restart forgets it
(only rollbacks done during recovery set it again), and Distribution guards are
not part of the request ordering. `warren status` lists open guards (the GUARDS table, `guards` with `-o json`); `apply|delete|stop|start
--node` wait for a guarded change's confirm or rollback (`guard` in the
answer). No guard applies when the principal is the node itself.

## Rollouts

```yaml
apiVersion: warren/v1
kind: Rollout
metadata: {name: bench}           # the Distribution's name
spec:
  distribution: sha256:...        # the exact version
  waves: [[ed25519:...], [ed25519:..., ed25519:...]]
  healthy: {running: 30s, present: [bench], timeout: 10m}
  onFailure: rollback             # or halt
  paused: false
  skip: []
```

A Distribution with `rollout: required` is applied on a node only while the
creator's Rollout names its exact digest and the wave holding the node is
open; selected nodes in no wave form the last wave. It waits
(`waiting-rollout`) for a Rollout that is missing, paused, or names another
version. Wave n opens when every key of the earlier waves has published
healthy evidence for the attempt (the Rollout uid and the Distribution
digest) or is in `skip`. **Missing evidence stalls** (a sleeping laptop);
`warren mesh rollout skip <rollout> <node>` signs a new Rollout version that skips
it (it prints `rollout <rollout> continues past <node>`); a skipped node's failure does not stop the others either. Within an
attempt only `paused` and `skip` may change.

Each node journals its progress before publishing it as
`Status/<node>/rollout.<name>.<uid>` (`subject` = the Distribution digest;
tombstoned once the Rollout is deleted or recreated with a new uid):
`applied`, then `healthy` once every enabled Program it owns has been seen running for
`healthy.running` (Warren's own observation, on its own clock: it saw the same
run going, a run being the instance, PID, start and digest the supervisor
reports, in two reports at least that far apart; and each Program the
candidate changed is in a process Warren first saw at or after the second of
the commit, not the one that was already running, as the supervisor reports
it: the supervisor is trusted to report each launch as a new process, see
[the supervisor API](supervisor-api.md); the start the supervisor
reports is only shown. It is one observation, so choose a window longer than
the time a failing program needs to fail; after Warren restarts the window
starts over; a wall clock that steps back by more than a second right after
the commit can make the new process look older than it, and the attempt
then fails), every service in `present`
runs, any guard was confirmed and any Warren upgrade promoted; `failed` (its detail says which Program was not healthy and why, for example
"the current run, a new one, restarted 3 times, seen for 1.5s of 30s", "seen
running for 0s of 30s over 1m40s; a supervisor must report again every few
seconds", "still the run from before the candidate's commit" or "pending (no
supervisor is connected)") when
`healthy.timeout` (10 minutes from the local commit; a restart starts it
again) passes first; `refused` when the node refuses the version for good
(conflict, a kind not accepted, ...). A node that does not accept the creator
at all publishes no evidence (see above), so its wave waits: skip it. `failed`, `refused` and `rolled-back` are
final: a terminal failure from an earlier or the same wave shuts the later
waves and runs `onFailure` on every node that applied the attempt, whatever
wave it is in. Only nodes a wave lists, or the Distribution selects, count as
evidence (an unlisted node counts by its reported platform). When the lockout
guard undoes a rollback, the node stays on the failed version: its decision
stays final (`failed`, never `healthy` afterwards), `onFailure` is `halted` and
does not run again for that attempt. A new attempt (another Rollout or
Distribution version) goes on.
`rollback` recommits the pinned predecessor's owned set (or tombstones the
owned set when there is none), keeping enabled-only edits and subject to the
current policy and the guard; any other intervening edit is a conflict and
nothing changes. `halt` leaves the candidate in place. An attempt that
upgraded Warren is not rolled back to the older binary: the node reports
`rollback-impossible` and halts. A node whose applied version already is
healthy reports `healthy` as soon as its wave opens.

## Warren upgrades

A Distribution whose bundle is a signed preset with `core:` (release key or
Node `trust.keys`) is a Warren upgrade. It is taken only from this node or a
creator granted `*` (an exact-key rule), and only on a node whose supervisor
can replace Warren (`core-unavailable` otherwise). The core binary is fetched
into the artifact store by sha256 like any artifact. Then:

1. With the creator's direct channel, Warren journals an attempt intent
   (digest, binary, principal, the bases of the preset's objects) and hands
   it to the supervisor (supervisor API, self-update phases). The old
   generation stays effective while the supervisor checks the new binary.
2. After takeover the candidate rechecks policy, membership, the Rollout
   gate and the bases, then commits the candidate generation (Warren's own
   Program and the preset's objects) tagged with the attempt.
3. When the supervisor accepts ready, the candidate closes the principal's
   channels and waits for the principal's confirm over a fresh pipe (the
   same confirm as the lockout guard); the supervisor enforces the confirm
   deadline on its own clock and promotes after probation.
4. On failure the supervisor restarts the old binary, which restores and
   replays, reverses only identities still at their candidate digests,
   restores the applied records and fences the version (`rolled-back`).

### What a restart costs a stream

A Warren restart or self-update (on the caller's node or the callee's) cuts
every service stream that runs through it: the bytes on the stream are not
carried over to the new process, and a stream that was open ends for both
ends. Warren does not try to keep it alive. It keeps the interruption short
instead. Measured with two nodes on one host (SIGTERM to Warren, the
supervisor starts it again), from the old process stopping to a new stream
carrying a round trip: about 0.3 to 0.6 s, of which the supervisor's relaunch
and Warren's startup are 0.2 to 0.3 s. The rest is the plugin Links
reconnecting (100 ms first retry), the peer session coming back, and the
service's presence being renewed (100 ms). A peer session younger than 5 s is
redialled with a backoff, and so is the stream of a new `Redial` that has not
yet held for 10 s (from 200 ms), so a restart soon after a program starts is
slower.

A program that holds a long-lived stream should use `client.Redial`
(or do the same itself): the first dial after a stream that held for 10 s is
at once, and the next ones come every 100 ms for 20 tries, so the stream is
back as soon as the restarted Warren and the target accept it. After that the
wait doubles from 200 ms to 30 s. The program decides what it needs on the
new stream (a terminal session replays or resumes at its own level).
`internal/e2e/restart` measures this.

### ServiceNames

For each ServiceName uid a Service of one of its Distributions pins, the
creator's Warren, while it holds the claim, endorses each selected member
once that member's Status shows it applied the exact digest, with an `owners`
reference to the ServiceName, and revokes those endorsements when the member
is no longer selected. Endorsements an operator made by hand are left alone.

## The update plugin

`warren-update serve` is a Program with a Service (`warren-update/2`, see
[openapi/update.yaml](openapi/update.yaml)) and a StoreAccess role (`read:
[Distribution, Program]`, `apply: true`). The four regular presets install
it; in a source build, `warren node add warren-update` applies the same objects
from the template beside the binary (`warren-update.warren.yaml`). It:

1. watches its store view and, on every change and at least every
   `--interval`, calls `POST /v1/store/apply` once, with a Distribution of
   its view (the next one if Warren no longer has it); the answer is
   Warren's decision and every artifact the node needs (the bundle
   of an eligible Distribution, the artifacts its bundle names with their
   URLs, those of committed Programs);
2. fetches each by sha256 from the update plugins of the other members, then
   from its https URLs under the local fetch policy (`--no-urls`,
   `--allow-host`, `--max-redirects`, `--max-bytes`; redirects must stay
   https);
3. uploads it with `PUT /v1/store/artifacts/sha256:<hex>`; Warren takes only
   artifacts it wants, hashes them as they are written, and discards anything
   that does not match, so a peer serving other bytes changes nothing. A
   stored bundle or Program artifact found later not to match its sha256
   (disk damage) is removed and wanted again, so it is fetched again;
4. serves this node's artifacts to the other members: only those this
   node's mesh names (see [store-api.md](store-api.md#apply-distributions-and-move-artifacts)),
   never what only another mesh sharing the machine's store holds.

The plugin decides nothing about eligibility or trust. Another plugin can
replace it through the same store API ([store-api.md](store-api.md)).

## Cleanup

Hourly, or with `warren node gc` (which prints a line such as `gc removed 3 objects (2 bundles, 1 artifact), freed 1.2 MiB, kept 5`; `-o json` gives the lists): extracted bundles go unless a committed Program
or an applied (current or pinned) version names them; each mesh rewrites
`<lib>/refs/<mesh>` with what it references (committed Program artifacts,
applied bundles and the artifacts they name, the artifacts of the pinned
predecessor's Programs, which a rollback restores, the seed's binaries and
those of an open supervisor switch), and the
store drops unreferenced artifacts older than 7 days, then more unreferenced
ones, oldest first, while it is above 5 GiB. Referenced artifacts are never
removed.

The store is shared by every mesh on the machine, so its rules are about
concurrency:

- `<lib>/lock` is held for the whole of a collection, for every refs write
  and for every store or lookup that hands out a path.
- A path handed out is claimed for the caller's mesh in
  `<lib>/refs/<mesh>.claims` in the same lock hold (a store, a lookup for a
  Program or a Distribution bundle, an install). A claim lasts 24 hours, which
  covers the time until the mesh's committed objects name the artifact and its
  own refs file takes over, and a crash in between.
- Nothing younger than an hour is removed, whatever the references say.
- A refs file lists digests only. A refs entry that is a symlink, is not a
  regular file or has a line that is not `sha256:<64 hex>` stops the
  collection with an error and removes nothing. `<lib>/sha256` and `<lib>/lock`
  must be real directories and files; the collection only ever removes
  `<lib>/sha256/<64 hex>`.
- A refs file starts with `# state <dir>`. The collection finds each mesh's
  supervisor seed through it and keeps the binaries the seed names: the running
  and previous Warren, the supervisor, and the old and new binary of an open
  attempt, and an open `supervisor-switch.json` (the old and new supervisor).
  Only the digest fields are read, with plain YAML or JSON, so a seed written by
  a newer supervisor (a phase or rule this build does not know) never stops
  collection. A missing file names nothing; a file that is not a small regular
  file, is not valid YAML or JSON, or is not a mapping (an object for the switch record) stops the collection, and the daemon logs
  the error at Warn each hour. When the state directory is missing,
  the refs file still counts until nothing has rewritten it for 7 days (a running
  mesh rewrites it at every collection, so a rename or a moved disk is safe);
  after that the mesh is taken as deleted, the file is removed and its binaries
  age out like any other unreferenced artifact. `warren mesh leave` resets the mesh's
  refs to the seed's binaries at once. One mesh never rewrites another's refs.
  Consequence: a state directory on a drive that stays unmounted for more than 7
  days while its mesh is stopped can have its binaries collected; the mesh then
  refetches what it needs or needs a reinstall.
- A mesh's own claims file is read leniently (bad lines are dropped, at most
  20000 claims are kept, the oldest first), so it can never stop an install.
- `warren apply` of a Program that names a stored artifact claims it for the mesh
  before the commit, closing the gap until the refs file lists it. `warren
  artifact add` and `warren bundle` claim for the chosen mesh (`--mesh`,
  `WARREN_MESH` or the only mesh); with several meshes and none chosen they claim
  nothing and say so, and the file is protected only by the one hour minimum age.

