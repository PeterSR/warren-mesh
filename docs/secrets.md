# Secrets

A **Secret** is a signed, mesh-scoped object that carries encrypted values
to the programs that need them, on the nodes that should have them. Only the
node that created it can read or change it, and only nodes it seals the data
key to can open it. Every node stores every Secret (they sync like any other
object), so the encryption, not the distribution, is what keeps the values
private.

The object:

```yaml
apiVersion: warren/v1
kind: Secret
metadata: {name: db, scope: ed25519:<creator>}
spec:
  nodes: [{endorsed: "label:tier=prod"}]   # restricted selectors: keys or endorsed claims
  programs: [bench]                       # Programs it may be delivered to
  epoch: <base64url of 16 random bytes>   # new with every value change
  recipients:                             # the creator is always one
    - {key: ed25519:<creator>, sealed: "hpke1:..."}
    - {key: ed25519:<server>,  sealed: "hpke1:..."}
  data:
    password: "aesgcm1:..."
```

Value names are letters, digits, `.`, `_` and `-`, start with a letter, digit
or `_`, are at most 63 bytes, and differ in more than case (they become file
names). A Secret holds at most 256 values and fits in one object (256 KiB).

## Using one

```
warren secret create db --endorsed label:tier=prod --program bench \
    --from-file password=./password.txt
warren secret create db --for server --for home      # change who gets it, keep the values
warren secret create db --from-file password=-    # new values from stdin: a new epoch
warren secret reveal db                           # a table of the values
warren secret reveal db -o json                   # the same as JSON, for a script
warren secret reveal db password | consumer       # one value, raw (to a pipe)
warren secret reveal db password --raw            # the same, to a terminal
warren delete Secret db
```

Values are read from files (`-` is stdin), never from the command line.
`--for` takes member names or keys (names are resolved to keys before
signing), `--endorsed` a claim (`member`, `ServiceName:<uid>`,
`label:<k>=<v>`), `--nodes` raw selectors as JSON. Without `--from-file`
the current values stay; without `--program` the current list stays.
`reveal` with a value name writes that value raw, byte for byte, because it
is meant to be piped; it is the one place Warren does not clean text for the
terminal, so when standard output is a terminal it refuses unless you pass
`--raw`, because a Secret's value can come from another member. Without
a value name it prints the Secret's name, creator and epoch and a table of
its values (a value that is not text shows as `<binary, N bytes>`), cleaned
of what a terminal could act on. With `-o json` it prints JSON in which every
character a terminal could act on (C1 controls, bidi and other format
characters) is written as a `\u` escape, so the output parses to the same
values and shows nothing hostile.
`reveal` works for the creator and for any node a Secret is sealed to; it
answers the local operator only.

A Program asks for a Secret by its creator and name:

```yaml
kind: Program
metadata: {name: bench}
spec:
  path: /usr/local/bin/bench
  secrets:
    - {name: db, from: "ed25519:<creator>", as: file}            # onChange: restart (default)
    - {name: api, from: "ed25519:<creator>", as: api, onChange: notify}
    - {name: env, from: "ed25519:<creator>", as: env}
```

- `as: file`: `$WARREN_PROGRAM_DIR/$WARREN_INSTANCE/secrets/<secret>/<value>`,
  directories 0700, files 0600, in place before the instance starts. The
  `secrets/` directory of an instance is reserved by Warren: it is written
  when the instance registers and when the deliveries change, and anything
  else in it is removed. A failure to write it is logged, removes `secrets/`
  (no older epoch stays), shows as `write-failed` in `warren status`, is
  retried with a delay doubling from 1s to 60s, and never stops other
  programs. Warren alone writes and removes `secrets/` (the supervisor never
  touches it). When an instance ends, its decrypted files stay until Warren
  has processed the supervisor's `ended` report, which removes the instance
  directory with them. While Warren is stopped, or never returns, they stay
  on disk. Two cases keep them until Warren restarts, even while it runs
  (both are logged): an `ended` report of another launch than the one
  registered, which Warren ignores, and an `ended` entry the supervisor
  dropped past its cap before Warren accepted it. Rotations are not written
  into such an instance. The first status report after Warren starts removes
  every instance directory left by instances that ended while it was not
  running. This matters under the
  `/tmp/warren-<uid>` fallback, which is on disk on some systems.
- `as: api`: `GET /v1/secrets/<name>` on `service.sock`, for Programs with a
  Service ([service-api.md](service-api.md#secrets)).
- `as: env`: each value becomes an environment variable of its name. Names
  must be valid environment names, may not start with `WARREN_`, and may not
  clash with the Program's `env` or another env Secret. The supervisor gets
  the values in the desired set (`secretEnv`) and must keep them in memory;
  `warren-exec` and the Go supervisor SDK never write them to disk, with one
  exception: `warren-systemd` hands them to systemd through a 0600
  `EnvironmentFile=` in a private directory of the per-mesh runtime
  directory, written just before `systemd-run` and deleted as soon as the
  start returns (also on error); leftovers of a crashed start are swept when
  `warren-systemd` starts. The values are never on a command line, and
  systemd keeps no copy (not in `systemctl show`, not in the transient
  unit). The `record-logs` helper that timestamps the program's output
  starts with an empty environment, so it holds none of them. Only the
  process's own `/proc/<pid>/environ` holds them, readable by the same user.
- `onChange: restart` (the default) restarts the program on a new epoch;
  `notify` does not, and the program learns of it from `GET /v1/secrets`
  (Programs with a Service only). Env delivery always restarts.

`warren status` lists every entry in its SECRETS table (`-o json`: `secrets`) with its state: `delivered`, `kept`,
`unavailable` (with the reason), `refused` (the entry asks for something this
node will not do, including env values that are not UTF-8 text without NUL),
`write-failed` or `undecryptable` (the delivered version's data key does
not open with this node's key, or one of its values does not decrypt, for
example because it was encrypted under another name). An undecryptable
version delivers nothing, as if the entry had failed a condition, and
affects that entry only: every other program keeps running.

## Secrets a program makes

A program whose StoreAccess role has `secrets: true` can create, read and
delete Secrets of its own through its [store socket](store-api.md#secrets-of-its-own),
for random key material it made itself. They are named `x-<program>-<name>` (the program's name for it has no hyphen),
sealed to this node alone, annotated `warren/by: local:<program>` and listed
for that program only. An operator can reveal or delete one like any other
Secret. They lapse when the node leaves, and Warren deletes
them when the program is gone.

## Who gets it

The **creator** keeps the recipients equal to the active members its `nodes`
select, while it runs: a newly selected member is added with the same epoch
(the data key sealed to its key); a member that is no longer selected (its
endorsement revoked, its membership lost, it left) makes a new epoch with a
fresh data key and re-encrypted values that it does not get. A node selected
while the creator is offline gets the Secret once the creator is back.
Recipients keep what they received: rotate (new values) to revoke.

A **recipient** node delivers Secret S to Program P only when all of these
hold, re-evaluated on every change of policy, claims, versions and Programs:

1. P's committed version was deployed by S's creator: its `warren/by` is the
   creator's key, or the creator is this node and P was applied here. A
   member that may deploy Programs here cannot name someone else's Secret
   into a program of its own.
2. The creator is accepted for `Secret` by the committed NodePolicy (this
   node's own Secrets need no rule).
3. S is the creator's current version, valid in this mesh, and not deleted.
4. S's `nodes` select this node, judged by this node's own view of claims
   (`by: self` names the creator).
5. S's `programs` lists P, and P's `secrets` names S by creator and name.
6. S is sealed to this node, and the seal opens with this node's key.

**Kept.** A record of each delivery (the creator and the exact version), with
that version retained in the store, outlives the creator's versions being
evicted. The gate answers `kept` for an entry, instead of stopping it, when
the entry has such a record and the gate cannot follow the creator, that is
when any of these hold:

- the creator is not an active member (revoked or left), unless it left and
  listed exactly that version in its Leave and a rule still accepts it, in
  which case the listed current version is simply delivered;
- the committed NodePolicy no longer accepts Secrets from the creator;
- the creator has no live version in the store (evicted, not yet synced);
- this node is not an active member itself (it is leaving or has left);
- the creator's current version has fields this node does not know (a newer
  creator): the old epoch stays rather than a guess.

A kept program keeps the epoch it already received (files stay, the API
answers, restarts deliver it again) but gets nothing newer. The record goes
when the Program or its `secrets` entry goes, when `warren delete --by
<creator>` runs, or when the creator equivocates (two distinct Leaves stored): an
equivocating key's versions are void, kept epochs included. A Leave that is
only blocked for now pauses the delivery without dropping the record. A blocked Leave
pauses delivery: env and `onChange: restart` programs restart without the
secret, their `secrets/` files are removed, and they restart again when the
block ends. A `refused`
entry keeps its record without delivering anything, so a kept epoch comes
back if the refusal ends before the entry or Program is deleted. Any other
failed condition (the Program not deployed by the creator, the Secret
deleted, not valid here, not selecting this node, not listing the program,
not sealed to this node) stops the delivery at once: the record goes, files
are removed and env programs restart without it.

## Cryptography

- **Node keys.** Each node's X25519 key is derived from its ed25519 key. The
  private key is the clamped first half of SHA-512 of the ed25519 seed (the
  scalar ed25519 signs with). The public key is the birational map
  `u = (1+y)/(1-y) mod 2^255-19` of the ed25519 public key, computed with
  `math/big`, refusing encodings with `y >= p`, points not on the curve, `x
  = 0` with the sign bit set, the identity, and every small-order result.
- **Data key.** A fresh random 32-byte key per epoch, sealed to each
  recipient with HPKE (RFC 9180, Go's `crypto/hpke`): base mode,
  DHKEM(X25519, HKDF-SHA256), HKDF-SHA256, AES-256-GCM, empty AAD. The
  `info` is the length-prefixed (4-byte big-endian) mesh id, Secret uid,
  epoch and recipient key fingerprint. Encoded `hpke1:` + base64url(enc |
  ciphertext).
- **Values.** AES-256-GCM under the data key, a fresh random 12-byte nonce
  per value, AAD the length-prefixed mesh id, Secret uid, epoch and value
  name. Encoded `aesgcm1:` + base64url(nonce | ciphertext).

So a sealed key copied into another recipient's slot, another Secret,
another epoch or another mesh does not open, and a value moved to another
name does not decrypt. The signature on the object stops anyone but the
creator from changing it, and the version order stops an older version from
replacing a newer one.

Plaintext is never logged, never published (program digests cover which
epochs a program runs with, not the values), and never written to Warren's
state; Warren zeroes the data keys and value buffers it handles when it is
done with them. Inside a node, programs run as the same user and are trusted
([threat model](architecture.md#threat-model)): the delivery gate prevents mistakes, not attacks by
another local program.
