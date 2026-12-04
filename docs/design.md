# Design decisions

This explains why Warren is built the way it is. What the code does is in
[architecture.md](architecture.md); the layers and their APIs are in
[layers.md](layers.md).

Warren is for a handful of personal machines owned by one person: a laptop,
a server, a pi. They should find each other, run services for each other and
update each other, without a control plane that itself needs hosting,
backups and upgrades.

## No central server

There is no coordinator, broker, hub or quorum. Every machine runs the same
`warren`, and any member can admit new members and publish objects. A
machine that is publicly reachable may help others meet, but only as an
ordinary member whose link happens to be configured that way.

Why: a personal mesh is small and often partly offline (a sleeping laptop, a
pi on a flaky network). A central server would be the one machine that must
always be up, and it would hold the keys to all the others. Without one,
losing any machine loses only that machine. The cost is that nothing can be
decided by majority: every rule has to work with only the signatures a node
can check on its own.

## Signed objects in a replicated store

Everything Warren knows is a signed object: a Kubernetes style manifest
(`apiVersion`, `kind`, `metadata`, `spec` or `body`) inside an envelope
signed with the writer's ed25519 key. Each node keeps the versions it holds
in SQLite, behind a checksummed journal, and passes on the exact signed bytes
to its peers.

Why:

- **Forwarding is safe.** A version can travel through any member, because
  the receiver checks the signature, not the sender. Two nodes that never
  meet still converge through a member they have in common.
- **No consensus is needed.** Each object has one writer (the node it is
  about, or its creator), so versions are ordered per writer and a newer
  version simply wins. Membership, names and labels come from Endorsements,
  which are themselves signed objects, so they replicate the same way.
- **A node keeps control of itself.** A change to a node's programs, links
  or policy that another member signs is only a request. The node checks it
  against its own NodePolicy and, if it accepts, signs its own version. Its
  committed state is always signed by itself, and revoking a member never
  rewrites what that member caused.
- **One format.** Local configuration, mesh wide facts and deployments are
  the same kind of thing, so they share one validator, one store, one sync
  protocol and one CLI (`warren apply`, `warren get`).

The journal comes first and SQLite second so that a crash at any point
leaves a state that replays to the same result, and so that a Warren upgrade
can be rolled back to a snapshot.

## Identity is a key, links are plugins

A node is its key. Every channel is TLS 1.3 with both sides proving their
key, run inside a raw pipe that a link plugin provides. The link only moves
bytes: it can be a tailnet, plain TCP, an SSH tunnel or a relay, and it
learns nothing it could use to impersonate a member.

Why: networks differ per user and change over time, and none of them should
be trusted with identity. Keeping links out of process, behind a small HTTP
API over a unix socket, means a new network is a new program, not a
change to Warren. The shipped links are plugins like any other; none is
built in.

## Supervisors as plugins

Warren starts nothing. A supervisor (`warren-systemd`, `warren-exec`, or any
program speaking the supervisor API) starts Warren from a seed file and
then runs the programs Warren's desired set lists. The supervisor also runs
Warren's own upgrades: it checks the new binary against a copy of the
database, hands over, and restores the old binary and database when anything
fails.

Why: how a process is started at boot, kept alive and sandboxed is a
property of the operating system (systemd, launchd, Scheduled Tasks, plain
process groups). Putting that in a separate program keeps Warren the same
on every platform. It also means the process that replaces Warren during an
upgrade is not Warren itself, so a broken new version cannot prevent its own
rollback.

## Several meshes per host

One machine can be a member of several meshes, for example a personal one
and one shared with family. Each mesh gets its own Warren process, key, state
and runtime directories and supervisor units, chosen by a local mesh name
(`--mesh` or `WARREN_MESH`). Only the content-addressed binary store is
shared.

Why: full separation is easier to reason about than one process with
per-mesh rules. A mistake or a compromise in one mesh's policy cannot reach
the other, and leaving one mesh leaves the others untouched. Sharing binaries
by hash costs nothing in isolation, because a hash names the same bytes for
everyone.

## The lockout guard

A remote change that could cut its sender off from a node (a Link,
Admission, Supervisor, StoreAccess or NodePolicy, or a program filling one of
those roles) commits only while the sender has a direct channel. It must
then become ready, and the sender must confirm it over a channel opened
after the change. Otherwise the node rolls it back on its own.

Why: with no server there is no out-of-band console. If a pushed link
configuration breaks the only route to a headless machine, nobody can fix it
remotely. The guard makes such changes prove that the sender can still reach
the node before they become permanent. The details are in
[updates.md](updates.md#the-lockout-guard).

## Deliberately not done yet

Some gaps are choices, made to keep the first version small and its trust
rules checkable by a single node:

- **No operator identity.** Removing a lost machine or freeing a name needs
  an authority above single nodes. Rather than invent one without a clear
  design, the envelope reserves a slot for an operator signature and nothing
  uses it yet; until then, whoever reaches a node's control socket is its
  operator.
- **No routing inside Warren.** Streams go only to members a link reaches
  directly. Relaying happens below the link API, where it cannot weaken
  the end to end key check.
- **One user per machine.** All programs on a node run as the same user and
  trust each other. Store access limits and the Secret delivery gate prevent
  mistakes, not attacks; isolation comes from containers or separate users.
- **Release trust by minisign keys only.** Keyless signatures and build
  provenance are published for people checking a release by hand, but Warren
  trusts only the release keys built into it ([RELEASING.md](../RELEASING.md)).

The current list of what is missing is kept in
[architecture.md](architecture.md#not-done-yet).
