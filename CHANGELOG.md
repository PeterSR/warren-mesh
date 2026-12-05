# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project
follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.1] - 2026-12-05

### Added

- `warren uninstall --mesh M [--force] [--no-backup]`, the inverse of `warren install`. The installed supervisor plugin removes its boot entry and stops the node's programs and Warren (its `uninstall --mesh` command, for `warren-systemd` and `warren-exec` on every platform), then Warren removes the mesh's state, runtime directory, refs and the binaries only it used. Each install has an ID (`install.id` in its state directory, repeated in the mesh's refs file and the retry record) and uninstall acts only on what carries it and the exact state path, so a different state directory, a stale retry record or a reinstall of the same name is never mistaken for it, and a directory with no seed or install ID and no Warren marker is left alone. Uninstall builds a read-only plan first, with every check that could fail for good, and only then acts, so a retry can always finish; refs that belong to another install are skipped with a note, a runtime directory with no Warren socket is left alone, and a supervisor that cannot be run is refused up front with the boot entry to remove by hand (`--force` skips it). `--dry-run` prints the plan and writes nothing, not even a lock file (an install made before IDs matches on the state path alone). It needs `--mesh` or `WARREN_MESH`, refuses while a supervisor switch is open or Warren still holds the store lock, and refuses a node that is still a member of a mesh with other members unless the node has left (`warren leave`) or `--force` is given. The state is archived first unless `--no-backup` (the archive holds the node's private key, and its path is printed), the state directory goes by a rename to a tombstone under the install lock, it names what it removed, and a retry after a partial failure finishes the job ([install](docs/install.md#uninstall)).
- Members share the routes they learned from the joins they admitted (`GET /v1/peer/routes`), so nodes with different sponsors, such as two servers burrowed from one laptop, reach each other without fixed `--peer` routes. A route is a candidate per key at its address, this node's own and shared ones alike, and only a dial's proof decides between them; the proven key is remembered across restarts. Members share the 256 slots for shared routes fairly, and this node's own routes have 256 of their own: past a cap only the giver holding the most loses routes, its oldest unproven first, so a member that floods routes, proven or not, cannot push out another member's or this node's own ([architecture](docs/architecture.md#join-and-admission)).
- `warren install` leaves a `warren` command in `$WARREN_BIN_DIR` (default `~/.local/bin`) unless a file is there already, so a burrowed node has one ([install](docs/install.md)).
- `process.Handle` in the supervisor SDK, a handle on one process that never refers to another that took its pid.
- A link plugin built on `sdk/link` hands Warren the TCP connection of each channel (`X-Warren-Hand-Over`) instead of copying every byte between it and Warren, which saves about a quarter of Warren's CPU per byte on a one-CPU machine and nearly doubles stream throughput on a multi-core one. The socket moves in a fixed exchange after the HTTP message that confirms it (Warren asks with one byte, the plugin answers with one byte that carries the socket, Warren acknowledges), and a descriptor attached to anything else is discarded. A plugin or Warren of an older version, and the ssh link's dialed channels, keep copying ([link API](docs/link-api.md#handing-over-the-connection)).

### Changed

- Version strings: release builds report the tag (for example `0.1.1`), and every other build reports a pre-release that sorts below it, such as `0.1.1-dev.20261205170804.g1a2b3c4` (the commit time, then the short hash, with `.dirty` before the hash for a modified tree). Snapshot and other non-release builds report a development version too. A development build looks named presets up in the release it works towards and says so when that is not published; set `WARREN_PRESET_DIR` or pass a preset file.

### Fixed

- `warren-systemd` no longer runs `systemctl --user show` for every launch several times a second, which kept the user manager at 20 to 28% of a CPU on an idle node. It watches a running unit's main process through a handle and asks systemd only once that process has exited.
- A Program's artifact no longer has its use time renewed on every reconcile (about every 20 seconds), only once it is an hour old. Each renewal changed the binary's change time, so every supervisor on the host hashed every program binary again on each inspection for a few seconds, a burst of over a CPU second per mesh.
- The peer endpoints that serve services and shared routes check a session the way the others do: they read the node's policy first, so a node that stops listening refuses at once, and an inactive member gets `403 not-member` instead of `404 no-target`.
- Opening a stream to another node no longer checks the peer certificate's signature a second time; the handshake has already checked it.
- `warren burrow` shows why a link refused the target, such as the SSH link's `user@host` form, instead of "bootstrap probe did not return a platform". A link plugin refuses a target with `400 bad-target` and a reason; other probe failures are logged by the plugin and still answered without their text.
- `warren preset keygen` never replaces an existing key file, and also writes the trust key (the `ed25519:` form) to `<file>.pub`, ready for `--trust-key` or a `trust.keys` file.
- A program that logs while it shuts down is no longer killed by its own log pipe. A stop signals the program's whole process group or unit, which included the helper that records its output; the helper died first, so the program's next line raised SIGPIPE and ended it before it finished. `docker compose up` run as a Program left its containers running that way. The helper now ignores the stop signals and ends when the program closes its output.
- Stopping or uninstalling a Program on the exec backend (`warren-exec`) also ends the children that left its process group or session, after the grace period. A child could keep running and logging after its Program was stopped and its binaries removed. The helper that records the output is spared while the program's processes are killed and then has up to a second to record what is left in the pipe; it carries its own marker, derived from the launch nonce by a one-way hash, not the launch token.
- A change staged by `warren apply` before the node joined a mesh could be dropped when the store failed to read the committed version: the error was taken for "nothing committed" and a status or object listing then unstaged the change. The error is now reported and the change kept, and stale staged changes are removed only by the commit step, which the loop also runs when the only staged change is a stale one.
- A staged change whose stored row cannot be read no longer stops the others from being committed or dropped. The status counts only readable staged changes in `staged` and names unreadable ones in a new `stagedUnreadable` field, and `warren delete Kind/name` drops an unreadable one.
- `warren --mesh NAME COMMAND` (and `--node`, `--runtime-dir`, `--state-dir`, `--debug`) work before the command as well as after it; a flag given in both places with different values is refused, and any other flag before the command says to put it after.
- `warren bundle` on a signed core preset checks the result against the release keys and the command's `--trust-key`, as `bundle verify` does, instead of failing with "signature by no trusted key" after writing the archive. A refused bundle is no longer left in the output file or the artifact store.
- The `instances` array of a program in the status is always present (empty for a stopped program), where it was left out; the OpenAPI `Program` schema now requires it.

### Security

- A node's store (`warren.db` and its `-wal` and `-shm` files) is readable by its user only (0600), in a directory only its user can enter (0700), and an existing install is tightened when Warren opens it. It was 0644.
- Text from other nodes, remote hosts and plugins can no longer print a forged extra line or reach the terminal unescaped: everything `warren` prints goes through one cleaning writer, `warren add --node` included, and `warren secret reveal` escapes control, bidi and format characters in its JSON. A single raw value (`secret reveal <s> <value>`) stays raw for a pipe and refuses a terminal unless `--raw` is given.
- TLS session resumption between members is explicitly disabled: the member check relies on a full handshake on every channel.
- A link plugin that made a handed-over socket blocking could hold a node's slots for unauthenticated connections, and threads, forever, since deadlines no longer reached the socket. Warren no longer depends on the flags of a handed-over socket: every read and write on one is a single non-blocking system call (MSG_DONTWAIT) waited on by Go's poller, so a plugin that clears or toggles O_NONBLOCK on its copy cannot hold a read or write past its deadline, nor pin an OS thread. Cancelling a stream open closes the channel. A plugin can no longer hand Warren a unix socket.

## [0.1.0] - 2026-12-04

Initial release.

### Added

- `warren`, one node per machine and mesh, known by an ed25519 key, with mutual TLS 1.3 to every peer and no server in the mesh ([architecture](docs/architecture.md), [design](docs/design.md)).
- One signed object model, replicated between members and committed through a checksummed journal into SQLite with snapshots and restore ([architecture](docs/architecture.md#objects), [store API](docs/store-api.md)).
- Several meshes on one machine, each with its own state and runtime directories, sharing one content-addressed binary store ([architecture](docs/architecture.md#on-one-machine)).
- Membership by one-time invites or admission plugins, and `warren leave` ([architecture](docs/architecture.md#membership), [admission API](docs/admission-api.md)).
- Services addressed as `service@node` over byte streams, allowed by selectors over endorsed names, keys and labels ([service API](docs/service-api.md)).
- The lockout guard, which rolls back a remote change that could cut a node off unless its sender confirms it over a fresh channel ([updates](docs/updates.md#the-lockout-guard)).
- Distributions and Rollouts that deploy objects and signed bundles to selected members, and `warren-update` to fetch them ([updates](docs/updates.md)).
- Warren upgrades itself under its supervisor, with a database check first and automatic rollback ([updates](docs/updates.md), [supervisor API](docs/supervisor-api.md)).
- Secrets sealed to each selected member and delivered to programs as files, on `service.sock` or in the environment ([secrets](docs/secrets.md)).
- `warren install` from signed presets or release bundles, and `warren burrow` to install a member on another machine over SSH ([install](docs/install.md)).
- Plugins `warren-systemd`, `warren-exec`, `warren-link-tcp`, `warren-link-ssh`, `warren-tailscale`, `warren-update` and `warren-bench`, built on a Go SDK under `sdk/`, with an OpenAPI 3.1 document for every API ([layers](docs/layers.md), [OpenAPI](docs/openapi/README.md)).
- `warren invite` goes through the link named by `--link`. Without it, the only link that is up and advertises an address is used. A node with several such links (Tailscale and TCP, say) answers 409 and names them, so the caller picks one ([install](docs/install.md)).
- A sponsor stores the address a joining node announces for itself on the join's link as a durable route back, so a burrowed or invited node can be reached by the node that sponsored it without a `--peer` argument. Only the node that admitted a key keeps the route, and it goes when the node stops being a member ([link API](docs/link-api.md)).
- Scripts (files starting with `#!`) are refused as a Program or Service executable, because Warren checks a running process by the hash of its executable. `warren artifact add`, `warren bundle` and `warren preset build` refuse them, so does `warren apply` for a path on the applying node, and a node that finds one at a path reports it in `warren status` instead of restarting it. Use the interpreter as the path and the script as an argument ([architecture](docs/architecture.md#services-and-streams)).
- The supervisor contract reports an instance as `stopping` while its stop is in progress and as `ended` once its process is gone. Warren removes an instance directory only on `ended`, and a deleted program's directory only once none of its instances is left; the supervisor removes nothing in Warren's runtime directory ([supervisor API](docs/supervisor-api.md#instance-states-and-who-removes-what)).
- Every Status a node publishes about itself has an owner that says, from the store, whether it should still exist, and one sweep retires the rest: the `program.<name>` Status of a deleted Program, the `rollout.<name>.<uid>` Status of a deleted Rollout and a program's own `x.<program>` Statuses. Retired Statuses are not republished and do not hold the node's version quota ([architecture](docs/architecture.md#objects)).
- A node serves its peers only the artifacts its own mesh names, since the store is shared by every mesh on the machine. A node that fetched a bundle but is in any state short of applied (such as `conflict`, `held`, `waiting-for-signer`, or a core preset waiting for its core binary) does not serve it or the artifacts it already fetched, so with the creator offline those nodes cannot help their peers ([updates](docs/updates.md#the-artifact-store)).
- Releases for linux, darwin and windows on amd64 and arm64, with presets and bundles signed by minisign release keys built into `warren` ([RELEASING.md](RELEASING.md)).

[Unreleased]: https://github.com/warren-mesh/warren-mesh/compare/v0.1.1...HEAD
[0.1.1]: https://github.com/warren-mesh/warren-mesh/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/warren-mesh/warren-mesh/releases/tag/v0.1.0
