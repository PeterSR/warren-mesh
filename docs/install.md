# Install and burrow

## Presets and trust

`warren node install` selects a release preset for the machine's platform.
`--preset` accepts a release preset name, a locally built YAML file, or an
HTTPS URL. Each preset has a detached `.minisig` signature. When selecting
a release preset by name, the signature must cover the requested name and
running version. The manifest must cover the target platform. Set
`WARREN_PRESET_DIR` to a directory of local release presets named
`<name>-<os>-<arch>.yaml` and their signatures.

| Preset | Targets | Default supervisor |
|---|---|---|
| `linux-systemd` | Linux amd64, arm64 | `warren-systemd` |
| `linux-exec` | Linux amd64, arm64 | `warren-exec` |
| `darwin-exec` | macOS amd64, arm64 | `warren-exec` |
| `windows-exec` | Windows amd64, arm64 | `warren-exec` |
| `minimal` | All six | `warren-exec` |

The four regular presets start the TCP, SSH and WireGuard links and the update
plugin. They include the Tailscale link and admission plugin, disabled until
it is configured and started. The minimal preset contains the core and a
supervisor. Build and sign a preset from binaries for one target with
`warren preset build --name NAME --platform OS/ARCH --artifacts DIR --key FILE`.
To customize the generated defaults, edit the YAML and sign it again with
`warren preset build --key FILE MANIFEST`.

Release builds of `warren` trust the release keys built into them at
release time (`warren preset keys` lists them; [RELEASING.md](../RELEASING.md)
describes the keys and their rotation). A developer build trusts none.
Supply more public keys with `--trust-key` or put keys, one per line, in
`trust.keys` in the local mesh state directory. Burrow also reads the local
committed Node object's `trust.keys`. `--sha256` pins the bytes in addition
to signature verification. Installation looks for artifacts by digest or
binary name under `--artifacts`, then in the library, then through HTTPS
URLs in the signed manifest. A supplied artifact must match its signed
digest. `warren preset verify` checks a preset file and its signature
without installing it.

`warren node install --bundle FILE` accepts a format 1 archive with an adjacent
detached signature covering the entire archive. Each release has one per
platform, `warren-<version>-<os>-<arch>.tar.gz`: the platform's default
preset as its `warren.yaml` and the binaries it names at the archive root,
for installing without network access. Build one with
`warren bundle DIR --out FILE --key FILE` and check one with
`warren bundle verify [--trust-key KEY] FILE`. The manifest names core and
supervisor artifacts and their hashes; embedded artifacts are placed at the
archive root under their binary names. A bundle that carries
`warren.yaml.minisig` is a bare preset and may hold nothing else.

## Install

A fresh install writes the mesh's key, signed objects and explicit
NodePolicy. The installer stores artifacts by SHA256 and hands the seed to
the selected supervisor, which installs its own boot entry. The mesh's
directories are selected by `--mesh`, `WARREN_MESH`, or the sole local
mesh, else `default`. `--state-dir` and `--runtime-dir` (or
`WARREN_STATE_DIR` and `WARREN_RUNTIME_DIR`) and `WARREN_LIB_DIR` override
the base directories. Use `--node` to choose the member name, and `--print`
to see the boot entry the supervisor would install without installing
anything.

Without join flags, install initializes a mesh. To join, use
`--join-file FILE` (or `-` for standard input) with an invite from
`warren mesh invite --out FILE`. Without `--link`, the invite goes through the
only link that is up and advertises an address. A node with several such
links (TCP and Tailscale, say) is refused with the links named, and you
pick one with `--link`. To use admission plugins, use
`--join LINK:ADDRESS`. The installed node remembers the authenticated
sponsor route, and the sponsor keeps the address the new node gave for itself
on that link as its route back (for as long as the node is a member) and
shares it with the other members, so nodes with different sponsors reach
each other too. A successful install also leaves a `warren` command in
`$WARREN_BIN_DIR` (default `~/.local/bin`) unless a file is there already,
which matters for a burrowed node: its installer ran from a staging
directory that is gone afterwards. A fresh install grants no remote
management by default.
`--grant KEY` creates a rule named `admin` that grants `["*"]` to the
specified key. Manage the policy after installation with `warren apply`.

`--supervisor` selects a shipped artifact name or a binary implementing the
supervisor API. On an existing mesh, invoke `warren node install
--supervisor PATH` to switch it independently of the preset. A bare name is
looked up in `PATH`, but only through absolute entries: one found through
`.`, an empty entry or another relative entry is refused, so give its path.

### Directories and users Warren refuses

Warren and its programs keep keys, secrets and sockets in these
directories, so it refuses ones another user could change. Each refusal
names the path and what is wrong with it.

- **The lib directory** (`WARREN_LIB_DIR`, by default `~/.local/lib/warren`
  on Linux and `~/Library/Application Support/warren/lib` on macOS) and its
  `sha256/` must be directories (not symbolic links) owned by the user
  Warren runs as, with mode 0700. A directory shared between users, or a
  volume mounted from the host into a container whose user has another uid
  (Docker with a host directory, the container running as root or as
  another user), is refused. Give each user its own lib directory, or make
  the uids match: run the container with `--user "$(id -u):$(id -g)"`, or
  `chown` the volume to the container's user, then `chmod 700` it. On
  Windows only symbolic links are checked.
- **A runtime directory you choose** (`WARREN_RUNTIME_DIR` or
  `--runtime-dir`): that directory, which holds one directory per mesh,
  must be owned by you with mode 0700, as must the mesh's directory in
  it, and neither may be a symbolic link. A directory with mode 0755, such
  as a fresh `mkdir ~/run`, is refused: `chmod 700` it, or use a directory
  of your own that is. The defaults (`$XDG_RUNTIME_DIR/warren`,
  `/tmp/warren-<uid>`, `~/.warren/run` on macOS) are made that way. On
  Windows only symbolic links are checked.
- **Another user.** Whatever calls the supervisor's sockets (Warren, and
  the `warren` commands that talk to the supervisor directly: `node install`,
  `logs` without `--node`, `node db rollback`) refuses a socket served by a
  process of another uid, and the runtime and lib checks above refuse
  directories of another uid. So `sudo warren logs` pointed at your own
  node (with `sudo -E`, or `--state-dir` and `--runtime-dir`) fails, for
  example with "served by uid 1000, not by this user (uid 0)". Run
  `warren` as the user that runs the node, without `sudo`; a node
  installed as root is managed as root.

## Several meshes on one host

One Warren runs per mesh, and everything that belongs to a mesh is under its
name: state `<state>/<mesh>/` (key, database, journal, `install.json`,
`trust.keys`, invites, burrow attempts, logs), runtime `<runtime>/<mesh>/`
(control, supervisor and program sockets), the supervisor's boot entry
(`warren-<supervisor>-<mesh>.service`, `org.warren.exec.<mesh>`,
`Warren-<mesh>`), child process identities (`WARREN_MESH` and the launch
nonce) and the mesh's refs file in the shared binary store. Binaries are the
only shared thing: `<lib>/sha256/<hex>/<name>`, content addressed and
checked by hash before they run.

A mesh name is a lower case DNS label of at most 16 bytes (letters, digits
and inner hyphens), not `lib`, not a Windows device name (`con`, `prn`, `aux`,
`nul`, `com1` to `com9`, `lpt1` to `lpt9`). Anything else is refused by every
command before a path is made.

Install the second mesh with its own name, and give its links their own
ports. A Link object has two sections the link plugin reads when it starts (the
core names no link provider): `shared` holds the values every node of the mesh
must carry identically (such as a port that peers dial), and `config` holds this
node's own values (its identity, its routes, key files). Set them at install with
the generic `--link-shared <link>=<file>` and `--link-config <link>=<file>`
(each repeatable), where the file holds the object (JSON or YAML) that replaces
that section of the preset's Link of that name:

    echo 'port: 7781' > tcp.yaml
    warren node install --mesh work --node laptop --link-shared tcp=tcp.yaml --preset ...

The first-party links read these keys, with these defaults when absent. In
`shared`: the TCP link `port` (7779; `--advertise` must name the same port or
only a host), the Tailscale link `port` (7778, used to listen and to dial
peers) and `tag` (`tag:warren`), and the SSH link `warrenPort` (7780). In
`config`: the SSH link's `port`, `self`, `routes`, `listen`, `identityFile` and
`knownHosts` (see below), and the WireGuard link's `listenPort` (UDP, 7782;
see [WireGuard link](#wireguard-link)), which is this node's own and so is
not copied by burrow. A key is read from one section only. The plugin's own
flags remain the fallback for a plugin run by hand. A file for a Link the preset
does not have is refused, and both kinds of override are recorded in
`install.json` so a retry must repeat them; a retry that differs is refused with
the Link and the section named. `--supervisor` cannot be combined with
`--link-shared` or `--link-config` on an existing install.
There is no automatic port search: the port is written into invites and
routes, so it stays where it was put. A port that is already taken is a bind
failure of the plugin: it retries for ten seconds (an instance being replaced
releases its port late), then exits with `cannot listen on <address>: ... in
use` in `warren logs <program>`, and the program shows restarts and a last
exit in `warren status`, with its link down. Link is a node-scoped object: each
node commits its own from its own install, and a join does not carry the
sponsor's sections. So a plain `node install --join-file` must be given the same
`--link-shared` as the mesh (a preset can carry it as well). `warren node burrow`
does it for you: it reads the sponsor's own Links and, for each one the
target's preset also has, installs the target with the sponsor's `shared`
section (`{}` when it has none) as `--link-shared`. It never copies `config`,
which is per node. A joined node compares the `shared` section of each of its
Links with its sponsor's Link of the same name (an absent, null or empty
section are equal); if they differ it logs a warning and `warren status` shows
a `note` on that link. `config` is not compared.

`warren node burrow` takes `--link-config <link>=<file>` (repeatable) as install
does: the file replaces that section of the target's Link of that name, and
burrow sends it to the target with the preset. It refuses a Link the target's
preset does not have, and still takes no `--link-shared`. The WireGuard link
needs this on a host that already runs another mesh: its `listenPort` is
`config`, not `shared`, so burrow does not copy it, and the default 7782 is
taken by the first mesh's plugin. Give the second mesh its own port when you
burrow:

    echo 'listenPort: 7783' > wg.yaml
    warren node burrow user@host --mesh work --link-config wireguard-netstack=wg.yaml

Warren does not look at other meshes' state to find a clash, because meshes
are isolated from each other; choosing distinct ports is up to you. A burrow
that was done without it leaves the new node's plugin on 7782. It retries
the port for ten seconds, logging `UDP port busy, retrying`, then exits with
`cannot listen on UDP 7782: in use` and the supervisor restarts it, again and
again: `warren status` shows its restarts and last exit with the link down,
and `warren logs wireguard-netstack` shows the message. Worse, it keeps
racing the first mesh's plugin for the port, so after that plugin restarts
either mesh may end up holding 7782. Fix it by applying the Link with the
node's own `config` (for example a `warren apply -f` of the Link with
`config: {listenPort: 7783}`, on that node or remotely) as soon as you see it.

The binary store is shared by every mesh on the host and finds each mesh's
state through its refs file. If a mesh's state directory is on a drive that stays
unmounted for more than 7 days while that mesh is stopped, its binaries can be
collected; the mesh then refetches them or needs a reinstall (see
[updates](updates.md)).

The runtime directory must fit the socket path limit with the mesh name in
it: `node install` and `node run` check it before anything is written and say how long
a mesh name can be here. The longest socket path under a mesh adds 70 bytes to
`<runtime base>/<mesh>`, so the base length plus the mesh name length is at
most 36 on Linux (limit 107) and 32 on darwin and Windows (limit 103); with
`$XDG_RUNTIME_DIR/warren` (21 bytes for uid 1000) a Linux name can be 15 bytes.

With several meshes here, `--mesh NAME` or `WARREN_MESH` is required for
every command; `--mesh` wins. Without either, the error lists the meshes. A
name that has no state here is named in the error as well.

## Uninstall

`warren node uninstall --mesh NAME [--force] [--no-backup]` (the mesh must be named
with `--mesh` or `WARREN_MESH`; a sole mesh is not picked for you) is the inverse of
`install` for one mesh. It undoes what install recorded, through whoever owns
each part:

- The supervisor plugin removes its own boot entry and stops the node's
  programs and Warren. This is the `uninstall --mesh <mesh>` command every
  supervisor has ([supervisor API](supervisor-api.md#operator-commands)),
  which a supervisor switch uses too; it is run from the installed seed, so
  the same command works for `warren-systemd`, and `warren-exec` on Linux,
  macOS and Windows, with nothing of any of them in the `warren` command.
- Warren removes the mesh's runtime directory, its state directory and its
  refs and claims files in the binary store, and the binaries only this mesh
  kept (what its refs, its claims and its seed name, minus whatever another
  mesh on the host still lists). Other meshes are not touched. The binary
  store is collected only by running nodes, so once the last mesh is gone
  nothing would remove them later; that is why uninstall does it.

It refuses while this node is an active member of a mesh with other members:
they would keep a dead member, and go on trying to reach it. Run
`warren mesh leave` first (the node can be uninstalled once a peer acknowledged
the departure), or pass `--force` to uninstall anyway. A node that does not
answer within a few seconds cannot say whether it is still a member, so it is
refused too while it holds a key, unless forced. A mesh the node is alone in
needs no `--force`. It also refuses while a supervisor switch is open
(`supervisor-switch.json`; finish it with `warren node install --supervisor`
first, since the other backend's boot entry would be left behind), and, after
the supervisor has stopped the programs, while Warren still holds the store
lock (it is still running).

Uninstall works in two parts: a plan, then the action. The plan is built
without changing anything, and every check that could fail for good is made in
it, so the action can fail only for a reason that passes (a supervisor that
errs, a full disk, a node still running) and a retry finishes the job.

The plan proves the directory is this mesh's install before anything is
locked or written (a dry run writes nothing at all, and never creates a lock
file; leftover tombstones are cleaned only once the plan is proven, in a real
run). It needs a supervisor seed or an install ID, and at least
one Warren marker in the directory (`node.key`, `warren.db`, `install.json` or
`store.lock`); a directory with neither is left alone, so a wrong `--state-dir`
cannot delete someone's files. Each install has an ID, made when the mesh is
first installed and kept in `install.id` in the state directory. The mesh's
refs file in the binary store repeats it (with the state directory's path) and
so does the retry record. The seed must name the mesh and both directories
(the error prints the seed's); the runtime directory is removed only when the
seed matched, its parents are private and it holds a Warren socket
(`control.sock` or `lifecycle.sock`), otherwise it is left with a note; the
binary store is the seed's
library, not `WARREN_LIB_DIR`. Run with a state directory other than the one
the mesh was installed with (a different `WARREN_STATE_DIR` or
`XDG_STATE_HOME`), it finds no state, removes at most its own retry record and
touches nothing else. An install made before IDs has none: it is uninstalled
only on an exact state path match (its refs file's state line), and gets an ID
the next time `warren node install` runs on it. A mesh with no seed gets no
supervisor call, and its runtime directory stays. The plan also checks the
seed's supervisor binary (present, and the hash the seed records): if it
cannot be run, uninstall refuses and names the boot entry to remove by hand,
and `--force` skips the supervisor step with a note that the boot entry may
remain. If the install changes between the plan and the lock (a concurrent
install), uninstall fails with "the install changed while planning, run
again".

If the mesh's refs file in the library belongs to another install (the same
mesh name under another state directory that shares the library), uninstall
does not refuse: it skips the refs and binaries with a note, and removes the
rest. Refusing would make this install impossible to remove for as long as the
other one exists. The other install's refs keep its binaries.

`warren node uninstall --dry-run` prints the plan (what it would stop, archive and
remove) and changes nothing.

Unless `--no-backup` is given, the state directory is archived before anything
is removed, once the node has been stopped so that its database is quiet. The
archive is `<state base>/<mesh>-uninstalled-<UTC time>.tar.gz`, beside the
mesh's state directory (mode 0600). It holds the node's private key: its path
is printed with that warning. Keep it safe or delete it; Warren never reads it
again. Binaries stored less than an hour ago are kept unless the mesh's own
refs or seed list them.

Uninstall names each thing it removed, and is safe to repeat. A step that
fails (a supervisor that cannot remove its entry, a full disk) stops it with
the state still in place; a record beside the state directory remembers that
the refusal check passed and where the archive went, so running it again
finishes the job without archiving a second time. The check is asked again on
a retry only if the node answers. The record is bound to the install ID: one
left by an earlier install of the same mesh name is ignored, and every
`warren node install` that is not `--print` voids it. The state directory is removed by
renaming it, under the install lock, to a hidden `.<mesh>.removing-<random>`
tombstone in the same directory and deleting that, so a concurrent install
starts clean (on Windows the locks are closed first, since a directory with
open files cannot be renamed). A stray tombstone is cleaned by the next
uninstall or install of that mesh; if the process died after the rename, the
node's private key sits in that hidden `.<mesh>.removing-*` directory until
then.
Run on a mesh that is not there, it says so and succeeds. If the state
directory is gone but the boot entry is not (a mesh removed by hand), no
supervisor seed is left to run the plugin from: remove that entry with the
platform's own tool.

## Burrow

`warren node burrow TARGET` takes `--preset`,
`--artifacts`, `--trust-key` and `--sha256` as install does. It uses the only
connected link that advertises
bootstrap. With several, select one by name with `--via LINK`. To run
a separate bootstrap plugin for this invocation, use
`--via /absolute/path/to/plugin`; such a temporary plugin runs with no Link
config unless `--via-config FILE` (JSON or YAML, absolute `--via` only) gives
it the `config` it needs, such as an identity file; its `shared` is empty.
Burrow takes no `--link-shared`, it copies the sponsor's own Links' `shared`
sections to the target; `--link-config` sets the target's own values, see above. A sponsor link with a reachable
advertised address is needed for the installed node's membership connection.
Select it with `--link LINK` when several links can advertise the sponsor.

Burrow probes the target platform, verifies its preset and gathers the
artifacts locally. The command uploads the core, signed preset, artifacts
and a private invite file. The SSH plugin delivers the invite as standard
input to the target's installer. A successful burrow proves membership
over an installed link using the key that redeemed the invite, or the key
the target proved for this run (see below). It grants the sponsor full
management by default. Pass `--unmanaged` to
start with an empty acceptance policy.

Repeat the same command after an interrupted reply. The target reuses its key
and install record, and the sponsor checks its saved invitation redemption.
The invitation expires after one hour and binds to the first key that redeems
it, but only once the sponsor's admission has accepted that key: a join that
an admission plugin refuses leaves the invitation unbound. If the invitation
expired and its key was never admitted (nothing redeemed it, or the join did
not finish), the retry starts over with a fresh one-hour invitation. The
sponsor marks an invitation spent, durably, right before it signs the key's
endorsement, and clears the mark only when the signing failed and the key did
not become a member. A spent invitation refuses every key, so a revoked key
cannot admit itself again with it, even if the sponsor stopped between signing
and answering. If the mark cannot be saved the join is refused as unavailable
and may be retried by the same key. A lost reply is retried through the key's
membership instead. A redeemed invitation is kept until the attempt completes
and is dropped seven days after it expired; neither a completed attempt nor a
re-run needs it.

Every run of the installer also gets a fresh random nonce, the target as
burrow named it and the sponsor's key (none of them secret). Once the
install is confirmed, the installer asks the target's running warren to
sign them, with its own mesh and key, through
`POST /v1/control/burrow-proof`, and prints
`warren-burrow-proof <key> <signature>`. The warren signs only while it is
an active member with nothing staged. Burrow reads proof lines from the
cleaned and redacted output, only when the run exited successfully, and
checks at most four of them against its own mesh, target, key and nonce.
A proof cannot be replayed into another run, and the signature is in a
context of its own, so it is never valid as an object signature (or the
other way round). If the target answers 404 for the proof, the installer
fails rather than leave burrow waiting.

Success is decided by membership, not by the invitation or the output. The
key is the one that redeemed this attempt's invitation, else the one that
proved itself for this run; if both exist and differ, burrow refuses and
names both. The burrow succeeds when that key is an active member with an
authenticated session (and, for a managed target, its management status
reads back the same key and mesh), and only then records the key. An
attempt that never completed succeeds without a proof only through its own
invitation's key. A completed attempt is re-confirmed from its recorded key
without a proof (the key proved itself once). A completed attempt never starts over
by itself. If its key is offline, burrow says so; if it is not an active
member (it left, was revoked, or the host was wiped and has a new key),
burrow refuses and names the state.

`warren node burrow TARGET --restart` is the only way to issue a new invitation to
a host that was already burrowed. It releases the old invitation and starts a
fresh attempt. A target that is already installed does not join again and
does not redeem the new invitation: its proof for the run decides, so a key
that is merely up in the mesh never completes an attempt by itself, and a
target name that now points at another machine records that machine's key.
A host that is installed for another mesh, or must get a different key, has
to be uninstalled first (`warren node uninstall`, see
[Uninstall](#uninstall)): the installer does not replace an existing install.

The target's output is shown prefixed with `target:`, with the invitation
replaced by `[redacted]` and control characters removed. Neither the output
nor the reported exit status counts as success by itself: a proof line only
names a key, which must then hold an authenticated peer session.

Delivering the invitation to a Windows target (through PowerShell) is not
tested in CI; reports are welcome.

`warren status --node NAME` (it takes `-o json` like `warren status`) and
`warren logs [PROGRAM] --node NAME` use the
member's peer session. The target's committed policy authorizes each call.
A policy can grant `status` and `logs` independently. `logs -f` stops
when the grant is withdrawn.

## Tailscale

The Tailscale plugin (`warren-tailscale`, Program `tailscale`, Link `ts` and
Admission `ts`) is in the regular presets but disabled. It needs tailscaled
running and logged in on the machine, and it reads tailscaled's local socket
(`/var/run/tailscale/tailscaled.sock`, or `--socket`). It only asks tailscaled
for its status and for who owns an address. Warren itself must be able to use
that socket, so check that `tailscale status` works for the user that runs
Warren's programs.

The tailnet needs three things. Every machine that takes part carries the tag
`tag:warren` (or the tag you choose, see below), for example
`tailscale up --advertise-tags=tag:warren`. The tailnet policy names who may
own the tag. And the policy lets tagged machines reach each other on TCP
7778, the plugin's port. A minimal policy that does both, to merge into your
own:

    {
      "tagOwners": {"tag:warren": ["autogroup:admin"]},
      "grants": [
        {"src": ["tag:warren"], "dst": ["tag:warren"], "ip": ["tcp:7778"]}
      ]
    }

The plugin listens on the machine's tailnet IPv4 address only. Its routes are
the online peers that carry the tag, and a connection from a machine without
the tag is dropped. Admission also compares names: a node's name must equal
its tailnet machine name (the first label of its MagicDNS name, `laptop` for
`laptop.tail1234.ts.net`), so `--node` on `node install`, `mesh invite` or `node burrow` must
be that name, or left out on a join, which then takes the machine name. See
[admission-api.md](admission-api.md#the-tailscale-plugin) and
[link-api.md](link-api.md#plugins-that-ship) for the rules.

To turn it on in an existing mesh, tag the machines and start the program on
every member that should use it. Program is a node-scoped object, so each
member has its own switch:

    warren start tailscale
    warren start tailscale --node laptop

The second form starts it on another member, if your policy allows you to
manage that member. Members that do not start it simply do not use Tailscale.
`warren stop tailscale` turns it off again, and `warren status` shows the link.

To join a new machine over Tailscale without an invite, the machine must
already be on the tailnet with the tag, and a member of the mesh must have the
plugin running. Then run on the new machine:

    warren node install --join ts:100.64.0.11:7778 --preset ...

`ts` is the Link's name. The address is the sponsor's tailnet IPv4 address and
the plugin's port (the sponsor's `tailscale status` shows the address). A
MagicDNS name will not do, because admission looks the address up in
tailscaled. The join happens during the install, so the new machine's own
plugin must already be running then, and the presets ship it disabled. Install
has no option to enable it, so use a preset of your own in which the Program
`tailscale` has `enabled: true`: edit a copy of the preset's YAML and sign it
with `warren preset build --key FILE MANIFEST` (see
[Presets and trust](#presets-and-trust)). Otherwise no link comes up and the
join gives up after two minutes. If you would rather keep the shipped preset,
join over another link with an invite and run `warren start tailscale`
afterwards.

The tag and the port are mesh-wide, because every member requires the tag and
dials that port. Set them in the Link's `shared` section, on every member.
For a new machine, pass them at install:

    printf 'tag: tag:ops\nport: 7790\n' > ts.yaml
    warren node install --link-shared ts=ts.yaml --join ts:100.64.0.11:7790 ...

For a member that is already running, change its Link and apply it (the link
restarts when its sections change). Do this on every member, with `--node X`
to do it remotely:

    warren get link ts -o manifest > ts-link.yaml
    # edit spec.shared: {tag: "tag:ops", port: 7790}
    warren apply -f ts-link.yaml

Change the tag in the tailnet policy and on the machines too. Without a
`shared` section the plugin uses `tag:warren` and port 7778.

## WireGuard link

The regular presets install a WireGuard link (Link `wireguard-netstack`,
program `wireguard-netstack`, running `warren-link-wireguard-netstack`) next
to the TCP and SSH links, and `warren node add warren-link-wireguard-netstack`
applies the same objects. It carries Warren's channels in WireGuard over UDP,
inside the plugin's own userspace network stack, so it needs no privileges, no
tunnel device and no kernel module. The plugin starts by itself and does
nothing until the node is a member of a mesh; see
[link-api.md](link-api.md#plugins-that-ship) for what it advertises and reads.

The plugin cannot be used to join, because a joiner's WireGuard key is in no
member's peer set until it is a member. Burrowing and joining go over the SSH
or TCP link as before, and the WireGuard routes come up by themselves as
soon as both sides have published their adverts, usually within seconds.
The first handshake of two nodes that publish at nearly the same moment can
take up to 5 s longer.

**Port and firewall.** The plugin listens on UDP port 7782 on every
interface (`listenPort` in the Link's `config`; 0 takes an ephemeral port, at
the cost of a changed advert after every restart). Peers send to it, so on a
host with a firewall allow UDP 7782 in. A home network behind a router needs
nothing for outgoing handshakes. Two nodes that can reach neither each other
(both behind NAT, no forwarded port) cannot have a session over this link:
Warren relays objects through other members, never sessions or streams, so
their objects still sync through the others but they talk over another link. `listenPort` is
per node and per mesh: a second mesh on one host needs its own, for example

    echo 'listenPort: 7783' > wg.yaml
    warren node install --mesh work --link-config wireguard-netstack=wg.yaml --preset ...

and `warren node burrow` takes the same `--link-config`
(see above). A port that is taken is retried for ten seconds, after which the
plugin exits with an error naming the port, and the supervisor restarts it:
`warren status` shows it restarting and the log says why. On macOS the
application firewall and on Windows the Defender firewall may ask, the first
time each version of the plugin runs, whether to allow incoming connections
for an unsigned program (binaries run from a content-addressed path, so an
update is a new program to the firewall and the prompt can come back): allow
it, or the link cannot receive and stays down. Other `config` keys: `endpoints` (names or
addresses to advertise first, for a host behind NAT with a forwarded port or
a DNS name), `autoEndpoints`, `keepalive`, `mtu`.

**Moving a mesh from tcp to WireGuard.** Warren keeps one session per member
and uses whichever route it dialled first, so a mesh keeps running over tcp
until tcp is stopped. To move node S, with the sponsor L, both running the
preset (tcp and WireGuard on):

1. Check that the WireGuard routes are up. On L, `warren status` lists the
   `wireguard-netstack` route to S as `up`, and on S (`warren status
   --node S`) the routes to every peer S must reach are `up` on
   `wireguard-netstack`. A route that is waiting behind the tcp session
   shows `up` too. The check is Warren's route state, not a handshake count.
2. From L, `warren stop tcp --node S`. This is a remote change to a Program
   that fills a Link role, so it is committed under the lockout guard: if L
   cannot reach S over a fresh pipe within the 120 s confirm window, S rolls
   the stop back by itself and tcp returns. No ssh rescue is needed.
3. Stop tcp on L last, locally, with `warren stop tcp`. A local stop is not
   guarded, so check L's routes first. If sessions do not come back on
   `wireguard-netstack`, `warren start tcp` on L restores them. Afterwards
   the tcp routes that stay (the sponsor's and the joiners') show
   `link down`; that is expected.

**Adding a node to a WireGuard-only mesh** needs tcp on the sponsor again for
the join (`warren start tcp`), because a join needs a link with an advertised
address and this link has none. Stop it again once the new node's routes show
`up`. **Leaving** works as usual; repeat `warren mesh leave` if it ends with `409`
because no route was up. After a leave the other members keep the leaver as
a WireGuard peer for 10 minutes so the acknowledgement gets back.

A node that moves (a laptop on a new network) still knows the others'
candidates and handshakes to them, and the other side learns the new address
by roaming. Two nodes that both moved, behind NAT, while neither has a session
with a member that can reach both, cannot find each other over this link; use
another link then.

## SSH link configuration

The regular presets install an SSH link (Link `ssh`, program `ssh`, running
`warren-link-ssh`) for bootstrap; `warren node add warren-link-ssh` applies the
same objects; re-adding it changes a Link `ssh` only as
[link-api.md](link-api.md#plugins-that-ship) says. Its Link accepts this configuration. `warrenPort` (the
loopback port every node's plugin listens on, default 7780) is the same on
every node and so is read from `shared` only; everything else is this node's
own `config`:

```yaml
apiVersion: plugin.warren/v1
kind: Link
metadata: {name: ssh}
spec:
  program: ssh
  shared:
    warrenPort: 7780
  config:
    knownHosts: /absolute/path/to/known_hosts
    identityFile: /absolute/path/to/client_key
    port: 22
    listen: true
    self: {name: workstation, address: user@workstation.example}
    routes:
      - {name: server, address: user@server.example}
```

`listen`, `self` and `routes` are optional for a bootstrap-only link. A route
or `self` address is `user@host` (an IPv6 host in brackets). `port` is the
sshd port (the ssh default when absent). `knownHosts` and `identityFile` must
be literal absolute paths (no `%`, quote, CR or LF). For SSH peer channels,
set `listen: true` on the remote node, so its plugin listens on
`127.0.0.1:<warrenPort>`, and allow that forwarding destination in its sshd;
channels reach it with `ssh -W`. The plugin has no flags besides `--dir` and
reads these sections from Warren when it starts, so it does not run by hand.
The SSH and SCP invocations use BatchMode and strict verification against
known hosts. They bypass user and system SSH configuration, disable agent
forwarding, and use the standard known-hosts files unless `knownHosts`
is supplied. OpenSSH with SFTP-backed `scp` is required. The target also
needs its account's login shell and, on Windows, PowerShell for bootstrap.
