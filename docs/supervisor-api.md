# Supervisor API

The supervisor is a separate program. It starts Warren, makes Warren's desired
Program set true, and owns process identity, adoption, logs, boot entries and
Warren's self-update deadlines. The Go SDK is
`github.com/warren-mesh/warren-mesh/sdk/go/supervisor`. Implement its `Backend` and
`Boot` interfaces to use the shared command, instance and update logic. The
wire API also supports supervisors written in other languages: such a
supervisor must report the status of running programs again every few
seconds (see [Instance states](#instance-states-and-who-removes-what)), or
its Rollouts fail.

[Supervisor OpenAPI](openapi/supervisor.yaml)

## Connections and authority

Both sockets are private to the mesh and the local user.

| Socket | Server | Purpose |
| --- | --- | --- |
| `supervisor.sock` | Warren | Handshake, desired Programs, instance registration and status, upgrade callbacks |
| `lifecycle.sock` | Supervisor | Health, local logs and stop, attempt coordination, manual database rollback |

Send `POST /v1/supervisor/handshake` over HTTP with `name`, `version`,
`contract: 2`, `backend`, `features` and the installed seed's `token`.
The handshake carries `contract: 2`; this is the only version Warren speaks.
The reply contains the mesh, the contract version and Warren's launch nonce.
Include the returned `X-Warren-Supervisor-Session` on subsequent requests on
that same connection. On EOF, reconnect and authenticate again. Warren and managed
Programs keep running while the supervisor is disconnected. A supervisor may
give Warren a connected file descriptor 3 at launch. The first-party
supervisors use `WARREN_SUPERVISOR_SOCK` and the Unix socket path.

A declared independent Supervisor on an ExternalProgram can register by
its role or Program name. Its handshake identifies it as independent and
omits the launch nonce. Only the seed-authorized supervisor can read desired
Programs, report their status, or call upgrade callbacks. Manually started
Warren supports an unmanaged supervisor for local development. Having no
seed token, it refuses a runtime directory, or the base above it, that is
not private to the user, as Warren does. Every client of the supervisor
SDK (`supervisor.sock` and `lifecycle.sock`) also refuses a socket that
another user serves, where the system reports the peer (Linux and macOS).

Operator calls to `lifecycle.sock` use `X-Warren-Supervisor-Token`.
Warren's intent and phase events instead use `X-Warren-Launch`. The
supervisor checks the active launch, the exact attempt digest, the current
phase and the deadline. It verifies journaled intent and confirmation with
Warren. There are no endpoints for supplying shell commands, choosing process
IDs, editing the seed, or naming arbitrary restore paths. Programs sharing a
local user account are trusted under Warren's node trust model. The socket
API also enforces its phase and authority checks when clients make mistakes.
Unknown fields in plugin messages are ignored. Operator request bodies
reject unknown fields.

## Programs and instances

The supervisor reads the complete desired set. Each entry has the full
`Program.spec`, the resolved executable and its SHA-256, the desired digest,
and a serial replacement flag when the roles require it. The values of the
Program's `as: env` secrets come in `secretEnv`: the supervisor sets them in
the process environment on top of `spec.env` and must never write them to
disk or log them (the SDK keeps them out of its saved launches). The digest
covers which secret epochs a program runs with, never the values, so a new
epoch restarts it. A disabled or
removed Program is stopped. Restart defaults to `always`, with
`on-failure` and `never` available. The SDK restarts after 150 ms,
doubling up to 30 seconds, and starts the backoff afresh once an instance
has run for 30 seconds. Stop timeout defaults to 20 seconds
and is at most 10 minutes; `replace.grace` is at most 24 hours. Warren
refuses a Program with longer values, and the SDK caps what it is given.
This also holds for a Program signed by a Warren older than v0.1.0,
which had no such limits: this version refuses it as invalid. Apply it
again with `stopTimeout` and `replace.grace` within the limits.
The SDK waits for a stop with a timeout in the background, so a process
that ignores SIGTERM does not hold up the supervision of the others; its
instances are reported as `stopping` until they have stopped, and a serial
replacement starts only then.

### Instance states and who removes what

`PUT /v1/supervisor/status` lists every instance the supervisor launched
that has not ended, with its state:

| State | Meaning |
| --- | --- |
| `starting` | launched, not yet ready (or its registration was refused) |
| `running` | its process runs |
| `stopping` | a stop is in progress: the process may still run |
| `failed` | the supervisor cannot inspect it and has not reported it before (after a supervisor restart) |
| `ended` | its process is gone and its stop, if one was started, has completed; `lastExit` says how, when known |

A supervisor must report again every few seconds for as long as programs
run, whether or not anything changed (the SDK asks for the desired Programs
and reports every 150 ms). Warren judges a program healthy for a Rollout or
a Distribution from what the supervisor reports, on its own clock: a run
counts for the time between the first report that had it `running` and the
start of the pass of a later report that had the same run `running` again.
A run is the `instance`, `pid`, `since` and `digest` of the entry together.

The supervisor is trusted local code and Warren does not try to catch one
that misreports what it runs. It must report each launch as a new process:
a launch must differ from the program's earlier processes in `instance`,
`pid` or `since` (in `instance` or `digest` when it reports neither `pid`
nor `since`). A `pid` alone may be reused, so a supervisor that reports no
`since` should use a new `instance`. It must not report an old process under
a new `digest`. A Program a
Rollout candidate changed counts only if Warren first saw its process (the
instance, pid and since, whatever digest; the digest too when it reports neither pid nor since) at or after the second of the
commit; this is a guard against honest mistakes, not against a lying
supervisor. The `since` of a running entry is otherwise only shown in `warren
status`: it may be missing or in whole seconds. A supervisor that reports only
on a change is never seen to have run for any time, so its Rollouts time out
and run `onFailure`; the failure names the program, how long it was seen
running and the error the supervisor reports for it, flattened to one line and
cut to 200 bytes. A report whose entry carries an `error` repeats what was last known
and is no sighting. Warren starts counting again when it restarts. A
supervisor should begin each pass with `GET /v1/supervisor/desired`, which
tells Warren that the report that follows was inspected after that time;
without it, only the time of the previous report of the session is known, and
the first report of a session without it may start a run but never extends
one.

An entry without an `instance` describes a program that has none:
`starting`, `stopped` (disabled) or `failed` (it exited and is not
restarted yet, or a backend error). `stopping` and `ended` need an
instance.

Warren owns the instance directory `programs/<program>/i<n>/`: it makes it
when the instance registers and removes it, with `in.sock` and the
`secrets/` it wrote there, when a report says the instance `ended`, and
only then. An instance missing from a report keeps its directory; that is
how a supervisor that restarted in the middle of a stop, or reports only
what it knows, cannot have a directory removed under a process that still
runs. The supervisor never writes or removes anything under `programs/`,
`secrets/` included: the decrypted files of an ended instance stay until
Warren has processed its `ended` report, and until Warren restarts if that
report is ignored (another launch) or dropped past the cap of unaccepted
ended entries. Warren removes a deleted program's directory
(`programs/<program>/`) once no instance of it is known (registered, or
reported and not ended). When Warren starts, the first status report also
removes the instance directories that it neither lists nor that were
registered since: instances that ended while Warren was not running.

The SDK keeps reporting an ended instance until Warren has answered `204`
to a report that carries it, and saves the list, so neither a supervisor
restart nor a lost answer loses it. Warren treats a repeated `ended` as
done. A supervisor that never reports `ended` (one written before this
contract settled) keeps every instance directory until Warren's next
start, which sweeps those its first report does not list. The SDK keeps at
most 64 unaccepted ended instances per program; older ones are left to
that sweep.

The supervisor records the launch before starting a process and sets
`WARREN_LAUNCH`, `WARREN_MESH`, `WARREN_PROGRAM_DIR`,
`WARREN_PROGRAM_STATE_DIR` (`<state>/programs/<program>`, in the mesh's state
directory, made by Warren and kept across reboots) and `WARREN_INSTANCE`. A
Program's own `env` cannot set any of these. It registers the instance and nonce so Warren can
create the instance directory before launch. The Service listens on the
instance's `in.sock`. Service requests include `X-Warren-Instance`.
Omitting it is allowed when only one instance is registered.

With `replace`, the supervisor starts a second instance and keeps the old
one routed while the candidate gets ready. The readiness signal is
`presence` (the default with `replace`), a connectable `socket`, or
`started` (alive for two seconds). The supervisor records and reports the
new current instance, then retires the old process after grace. Streams
already connected to the old process can finish during grace. Programs
without `replace`, Link Programs, and raw or explicitly listening Services
stop before starting their replacements. Status reports both instances while
they overlap.

An error supervising one program concerns that program only. The SDK
reports it in the program's status (`error`, shown as the program's
detail) and goes on supervising the others, trying the failed one again on
its next pass. A launch's own process whose environment or executable
cannot be read (it is not dumpable: it called `prctl(PR_SET_DUMPABLE, 0)`,
or it is a setuid or file-capability binary) cannot be confirmed to run
the binary Warren checked, so it is never taken for the program: the
supervisor stops it and counts a failed start whose reason says so. It can
still be stopped because its identity rests on what stays readable: for
`warren-exec` the pid and start time the launch helper recorded before
exec, for `warren-systemd` the launch's own unit. A process that left its
process group is signalled alone.

### Bounds on a status report

Warren shows a report in Statuses the whole mesh reads, so it cuts rather
than refuses what is too large (one odd entry must not hide the rest of the
report, the sightings that health is judged from included):

- `error` and `lastExit.reason` are cut to 512 bytes on a character
  boundary and end in `...` (the SDK's own cut, 512 bytes and `...`, is kept
  as it is).
- `lastExit.signal` is cut to 32 bytes.
- A `digest` that is not a `sha256:` digest is dropped: the entry has no spec.
- A report of more than 4096 entries is refused (400), so the supervisor
  keeps what it holds and reports again. Warren drops no entry of an accepted
  report: it tracks every live instance and cleans up every ended one.
- A supervisor sends at most 4096 entries in a report (the SDK sends the live
  ones and as many ended ones as fit, and the rest in later reports). Warren
  logs a refused report at warning level, at most once a minute.
- A program's published Status lists at most 32 instances (the current one
  first, then the other live ones, then the newest) and says how many it left
  out as `instancesOmitted`.

If a Status of Warren's own (never one a program wrote, which is published as written or refused) is still too large to sign, Warren shrinks it
before signing, in this order: each instance keeps only its identity, state,
restart count and `current` mark (the count of instances stays); lists are cut to 16 entries
with a `<field>Omitted` count; at last only the state, start and subject stay,
with a detail that says the Status was shrunk. It logs that at warning level.
The Status always carries its state (when that is a valid one).

### Observing a launch's process

Both first-party backends answer "is this launch's process running?" with
one primitive, `sdk/go/internal/procobs`, which the SDK exports to plugins as
`process.Observe`. Its verdict is one of five, and it never depends on the
order in which a process's files were read:

| Verdict | When | Backend contract |
|---|---|---|
| Launching | the launch helper still holds its launch lock (`warren-exec`): before or inside its exec | running |
| Running | alive, past its exec, holding the launch's binary (or, before its exec, the supervisor's own executable) | running |
| Exited | the whole process has exited, been reaped, its pid holds another process, or its record is from an earlier boot | not running, with the exit status when its reaper recorded one |
| Mismatch | alive and the launch's own, running another image | error wrapping `ErrImageMismatch` |
| Unverifiable | alive and the launch's own, its executable or environment unreadable (denied) | error wrapping `ErrUnverifiable` |

The rules behind it:

- **Launching comes from the launch lock.** The `warren-exec` launch helper
  holds `<nonce>.lock` (close-on-exec) from before it records its pid until
  its exec, and the kernel releases it only once the program's image is in
  place. While it is held, nothing else is read.
- **Exited comes from a process handle opened before any read**: a pidfd on
  Linux 5.3 and later, bound to the recorded start time, so a reused pid
  never passes for the process. A process has exited when its whole thread
  group has: a program whose main thread exits before its other threads (a
  C program that calls `pthread_exit` on it, or a Go helper that execs from
  another thread) is running while any thread runs, and is read through
  that thread. Without a pidfd (an older kernel, a seccomp filter) the
  handle checks the start time and every thread's state, with the same
  meaning. On macOS one `kern.proc.pid` sysctl gives the start time and the
  state, and one `kern.procargs2` sysctl the executable path and the
  environment; no `ps` is forked.
- **Every other read only counts if the process is alive after it.** A read
  of the environment or the executable that failed, came back short (the
  kernel ends `/proc/<pid>/environ` early when the process exits mid-read),
  or looked wrong while the process exited is not an error: the answer is
  Exited. A read that fails while the process lives (inside an exec) is
  retried for two seconds, then reported: denied as Unverifiable, anything
  else as an error the supervisor retries on its next pass. Where the
  environment is checked at all (a legacy `warren-exec` record), one without
  the launch's `WARREN_LAUNCH` and `WARREN_MESH` is a "launch or mesh
  mismatch" error at once unless the executable changed between two reads,
  which is the evidence of an exec in flight and keeps the retry.
- **An exit comes with its status, or waits for it.** The status belongs to
  whoever reaped the process. `warren-exec` reaps its own children and then
  writes the status, so Inspect waits for that write instead of reporting an
  exit without a status. `warren-systemd` waits for systemd to clear the unit's main
  pid and report how it ended. A process that exited while no supervisor
  watched it (adopted after a supervisor restart) has an unknown status:
  the supervisor records `lastExit` with no `code`, no `signal` and the
  `reason` "exit status unknown: the process exited while the supervisor was
  away". A `restart: on-failure` program is restarted then, since a clean
  exit cannot be proven, but this exit does not count toward the crash-loop
  backoff. A launch this supervisor process made that ends with no status
  never ran or vanished without a trace, so it is a failed start that does
  count toward the backoff: its `reason` is "the launch did not start: ..."
  (the start error, Warren's refusal of the registration, or "could not
  reach Warren to register"), or "the launch ended without a recorded
  status", with no `code` and no `signal`.
- **Identity.** The `warren-exec` launch helper records its pid, its start
  time and the machine's boot id before its exec; pid, start time and boot
  id name the process, so its environment is not read on every pass. A
  record an earlier version wrote, without a boot id, is checked against
  the launch's environment as before. `warren-systemd` takes the pid systemd
  reports for the launch's unit, which is the proof the pid is the launch's,
  and does not read its environment, since a program may rewrite its
  environment memory (as postgres and nginx do) and that would fail every
  pass; it still checks the executable. If that pid has meanwhile been taken
  by another process, it asks systemd again.
- **Stop** signals through the handle: the process alone (a process that
  left its group) through the pidfd, the launch's process group by its id
  only while its leader has not exited, which keeps the id from being
  anyone else's.

The exec backend's reach has a limit. A stop ends the program's process
group and the descendants it tracked while the program ran (children that
left the group, in a session of their own, are found by walking the process
tree). A program that daemonises before the stop, so that its child is
reparented away from the tree, escapes the exec backend: nothing ties that
process to the launch any more. The systemd backend does not have this limit,
because the launch's cgroup holds every process that descends from it, however
it detached.

A second limit applies when the program has already exited before the stop: a
child still in its group that cleared its environment and does not hold the
log pipe cannot be proven to be the launch's, so it survives the stop (for
example `env -i cmd >/dev/null 2>&1 & exit`). The systemd backend's cgroup
covers this case.

The first-party plugins adopt a launch only after checking its recorded
identity. `warren-systemd` uses user units named per mesh, Program, instance,
and nonce. `warren-exec` uses process groups and validates the recorded
process identity on Unix. On Windows the plugin creates each process in a
kill-on-close Job Object (`KILL_ON_JOB_CLOSE`), so there is no surviving
process to adopt after the supervisor exits. A supervisor restart on Windows
therefore kills Warren, and an in-flight self-update attempt fails and rolls
back instead of resuming. On Unix the new supervisor adopts the running
launch and resumes the attempt from the seed.

## Seed and local takeover

The supervisor alone writes `<state>/<mesh>/seed.yaml`. It replaces it
atomically and syncs it before acting on changes. The seed contains the
mesh, state and runtime paths, log level, token, supervisor binary, current
and previous Warren binaries, current launch nonce and any attempt.
An attempt identifies the candidate and predecessor, both launch identities,
the pre-attempt generation, its phase, the pinned snapshot, and deadlines.

1. The local trigger journals the candidate hash, principal and base before
   the supervisor records the intent. The supervisor gets a consistent
   database and journal copy and runs the hash-verified candidate's
   `node check-upgrade --db <copy>`. This command runs migrations and replay on
   isolated data. Pass `--journal` for the journal to check. The supervisor
   first asks the running binary which journal format it writes
   (`warren node journal-info`) and passes it as `--old-journal`, so a
   candidate that would write a journal its predecessor cannot replay is
   refused before the attempt starts. A manual rollback check adds
   `--read-only`.
2. The supervisor records `checked` and starts its ten-minute ready
   deadline. It stops the old Warren before starting the candidate.
3. The candidate takes the store lock, writes a snapshot and waits for
   the supervisor to record `migration-may-have-run` and pin the snapshot.
   It then migrates, commits the candidate generation, binds its sockets,
   reconciles and reports ready.
4. Ready starts the 120-second confirmation window. The local node
   journals its confirmation automatically. The supervisor records it
   before the window closes, probes candidate progress during probation and
   promotes after five minutes of continuously ready uptime. Remote commits
   are held during this period. Until promotion every journal entry must be
   readable by the predecessor.
5. On failure the supervisor stops the candidate, then starts the
   predecessor. If migration may have run, `WARREN_RESTORE` selects the
   pinned snapshot. Warren restores and replays the journal, reverses only
   the candidate identities still current and fences the failed digest.
   The supervisor clears the attempt after the predecessor acknowledges
   recovery. A durable settlement record makes cleanup retryable after
   promotion or rollback.

A self-update starts from a signed core preset Distribution from a key the
committed NodePolicy lets in for `*`; its candidate waits, after ready, for
the remote principal's confirm over a pipe opened after ready (see
[updates.md](updates.md#warren-upgrades)) before it reports `confirmed`.
Test builds (tags `warren_upgrade_test` and `warren_upgrade_candidate`) add a local
trigger and a synthetic migration for the integration tests.

The optional `libDir` seed field records the artifact library chosen during
install so Warren reopens the same library at boot.

## Operator commands

- `warren node install --supervisor <name-or-path>` installs the local role or
  switches to a different supervisor. It hands a temporary seed input to
  the plugin's `install --seed <file> --mesh <mesh>`. The plugin owns the
  boot entry. `--print` displays the entry. The CLI stores initial binaries
  by SHA-256. A fresh install takes a preset or bundle
  ([install.md](install.md)).
- Switching journals the old seed and candidate identities in a durable
  local record before running the old plugin's `uninstall --mesh <mesh>`.
  Run `warren node install` again to resume. Before touching the old supervisor
  it verifies the candidate and has it build its boot entry without
  installing. On failure it removes the partial candidate, or, when the
  candidate cannot uninstall itself, reinstalls the old seed and boot entry
  anyway and reports the failure. The switch
  completes after the candidate starts Warren and completes the
  seed-authenticated handshake.
- `warren node uninstall --mesh <mesh> [--force] [--no-backup]` removes the mesh
  from the host. It runs the installed plugin's `uninstall --mesh <mesh>`,
  which removes the boot entry and stops the programs and Warren (from the
  installed seed, so it needs no knowledge of the backend in the CLI), then
  removes the state, runtime and refs Warren owns ([install.md](install.md#uninstall)).
- `warren node db rollback [--to <snapshot-id>] [--previous]` defaults to the
  most recent retained snapshot and current binary. It refuses an open
  guard or attempt. The selected binary must replay the snapshot and
  journal in an isolated check. A successful request schedules restore and
  retains the snapshot's schema on subsequent starts. Journaled committed
  changes are replayed. `--previous` selects the predecessor binary.
- `warren logs [program] [--instance iN] [--since <RFC3339>] [--tail n] [-f]`
  reads timestamped local logs from the supervisor (with `--node`, a
  member's logs through the remote reads, [install.md](install.md)). Log lines identify the
  Program and instance. `--tail` defaults to 100. `-f` follows new output.
  Each instance logs to `<state>/<mesh>/logs/<program>/<instance>.log`.
  The SDK keeps the logs of a program's 32 newest instances that no
  longer run, and at most 64 MiB of them (the newest is kept even when it
  alone is larger), deleting the oldest when the program starts a new
  instance (a removed Program's logs are pruned to the same bound once its
  processes have stopped). A running instance's log, Warren's own included, is
  truncated when it grows past 64 MiB and goes on with a line that says
  so; on Windows, where the log is opened for appending only, it is not.

Both supervisors are built on [sdk/go/supervisor](../sdk/go/supervisor);
`warren-exec` runs programs with [sdk/go/supervisor/process](../sdk/go/supervisor/process).
`warren-systemd` uses a systemd user boot entry. `warren-exec` uses a
systemd user entry on Linux and a LaunchAgent on macOS. Its Windows install
starts the supervisor and prints the Scheduled Task registration command.

The Windows launcher supplies process-creation attributes for Job assignment
and explicit handle inheritance. [Windows process creation attributes](https://learn.microsoft.com/en-us/windows/win32/api/processthreadsapi/nf-processthreadsapi-updateprocthreadattribute)
