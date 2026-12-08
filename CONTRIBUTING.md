# Contributing

Thanks for considering a contribution. You need Go 1.26.3 or newer. The WireGuard link plugin builds and tests on Go 1.26.11 only; the module tool skips it on any other Go (set WARREN_REQUIRE_RELEASE_GO=1 to make that an error).

The repository has several Go modules, built alone with the workspace off.
`go run ./scripts/modules` runs a go command in every module (the command line
CI uses), so every command below goes through it:

```
go run ./scripts/modules go test -race -short ./...        # the fast run, CI on pull requests and main
go run ./scripts/modules go test -race -timeout 40m ./...  # the full run, end-to-end meshes included
gofmt -l .                                                 # must print nothing
go run ./scripts/modules gen -check                        # module rules and generated files
go run ./scripts/modules go mod tidy -diff
go run ./scripts/modules go vet ./...
go run ./scripts/modules -goos darwin go vet ./... && go run ./scripts/modules -goos windows go vet ./...
go run ./scripts/xbuild              # all six release platforms build
go run ./scripts/notices -check      # THIRD_PARTY_NOTICES covers every linked module
go run ./scripts/testlint            # no sleeps or fixed deadlines in tests
go run ./scripts/layerlint           # packages import only their own layer or lower
```

To test some packages only, name them after `--`:
`go run ./scripts/modules go test -race -- ./internal/daemon/...`. The tool
sends each pattern to the module that owns it.

There is no committed `go.work`: a workspace lets a plugin compile an import of
the core, which CI refuses. For an editor or an ad hoc command you can opt in
with `go work init && go work use -r .`; `go.work` and `go.work.sum` are
ignored by git. Check with the commands above (they set `GOWORK=off`) before
you push.

A new package has to be placed in a layer (`scripts/layerlint/layers.txt`; see
the Layers section of `docs/architecture.md`).

CI also runs `go mod tidy -diff`, staticcheck, govulncheck, golangci-lint
and actionlint (see `.github/workflows/test.yml`).

The OpenAPI documents under `docs/openapi` are the contracts. Tests hold every
handler against its document: the routes, the examples, and the request bodies
broken one rule at a time. A change to an API changes its document with it.
The plugins under `plugins/` are Go modules of their own that import only the
SDK under `sdk/go/`, never `internal/`; the compiler (with the workspace off),
`go run ./scripts/modules gen -check` and the layer lint check it.

Two smoke tests need more than Go: `go run ./scripts/release/dryrun` runs the
release pipeline with throwaway keys (goreleaser), and
`go run ./scripts/smoke/supervisors` installs and runs both supervisors in a
disposable container (podman). Tests that need a real systemd user manager run
only with `WARREN_TEST_SYSTEMD=1`, which the container sets.

## Tests

A failing test is a bug: in the product or in the test. CI never retries one,
and a flake is fixed, not rerun.

- Wait on the exact condition the next step needs, with `sdk/go/testkit/testwait`
  (`testwait.For`, `testwait.Recv`), not on a proxy for it (a channel is up,
  but is the peer's name known yet?) and not on a fixed time.
- No `time.Sleep`, `time.After`, `time.NewTimer`, `time.Tick` or
  `time.Now().Add` to synchronise. `go run ./scripts/testlint` refuses them
  in `*_test.go` files, and CI runs it.
- Temporary files and directories come from `t.TempDir()` or `os.TempDir()`, never a
  literal `/tmp` (`go run ./scripts/testlint` refuses it; `// tmp:ok <reason>` allows a
  path that is only data). On a host where `/tmp` is tmpfs (Fedora), tmpfs counts
  against memory caps and is often full: run the whole suite with a short disk
  `TMPDIR` (for example `TMPDIR=/var/tmp/wt`). Keep it short: unix socket paths are limited to
  108 bytes on Linux and 104 on macOS, and the tests that start meshes need the
  directory to be at most 34 bytes on Linux (30 on macOS) until a shared short
  socket directory lands. The packages that use
  `warrentest.Main` point `TMPDIR` at a disk directory themselves; the others do not
  yet.
- The timeout of a wait is a safety net, 60 seconds by default, scaled by
  `WARREN_TEST_TIMEOUT_SCALE`. Never shorten it to make a test faster, and
  never lengthen it to make a flake go away.
- The rare legitimate use (a fake program that must stay alive, a delay the
  test measures, a short check that something does not happen) carries a
  trailing `// testwait:ok <reason>` comment on the same line.
- A test goroutine does not use the test's `t`, whether `t.Fatal` or a
  helper that takes `t` (`testwait.Recv(t, ...)`): the helper fails the
  wrong goroutine, and after the test has returned it panics. Send the result
  on a channel and assert in the test's own goroutine. Only `Error`, `Errorf`,
  `Log`, `Logf`, `Name` and `Helper` may be called from another goroutine.
  `go run ./scripts/testlint` refuses the rest (rule `testgo`). It follows
  an alias (`tt := t`, `testing.TB(t)`), a closure held in a variable and
  started with `go f()` or `.Go(f)` or called from inside a goroutine, and
  function literals passed to `.Go(` (`sync.WaitGroup.Go`, errgroup). A test kept in a struct field is out of its reach.
- Some lint rules start from a baseline, `scripts/testlint/baseline.txt`: the
  sites that existed when the rule was added, per rule, file and function,
  with a count. A new site fails, and so does a count that is higher than
  the sites there are, so the file only shrinks and every fix lowers it in the
  same change. CI also runs `-since <base branch>`, which compares per rule,
  file and function and rejects a new line or a higher count (a swap between
  two functions is growth too). A commit of the change with a trailer
  `lint-baseline: <rule> <file>:<function> [<file>:<function>...]` waives the
  growth at those sites of that rule, for a renamed function or an exception
  that review agreed to, and nothing else; it never waives that a new rule
  lists every one of its sites. The checkout needs the history back to the
  base branch. A push to main skips the `-since` check: the pull request that
  was merged ran it, and a squash merge loses the trailer, so a waived growth
  would fail there. Put the trailer in the pull request's commits, and keep
  it in the squash commit's message too. `-print-baseline` prints what exists
  now; never use it to add a site.

A commit that fixes a bug carries a test that fails without the fix. Check
that it does, in the audit of the fix: `go run ./scripts/fixcheck <commit>`
runs the tests the commit added or changed with the fix (one that fails there
is reported as broken), then puts the parent's version of the commit's
non-test Go files back in a temporary worktree (files of a test-only package
in `layers.txt` count as test code and stay) and runs them again. Each one
must fail (a test that does not even build without the fix is reported on its
own: it needs a name the fix adds, which shows less), and any that passes
guards nothing. Benchmarks are ignored, and a skipped test is reported as
skipped. It is not part of CI; if it ever runs there, the checkout needs the
commit and its parent (`fetch-depth: 2`).

## File system primitives

Production code goes through `sdk/go/lib/fsutil` for the few things that are
easy to do almost right: `fsutil.ListenUnix` for a Unix socket (it is placed
whole, so a client that sees the path can connect, and closing it never
unlinks a newer socket), `fsutil.Lock` and `fsutil.TryLockFile` for a lock
file (one wait and cancel behaviour), and `fsutil.ReadSmall` for a small file
(checked once it is open, so a replaced path cannot be misread). `go run
./scripts/testlint` refuses a raw Unix listener, `syscall.Flock`,
`LockFileEx`, and an `os.Stat` of a path the same function then reads with
`os.ReadFile`, outside `sdk/go/lib/fsutil`. The rare legitimate use carries a
trailing `// fsutil:ok <reason>` comment on the same line.

## Connections

A network connection has one owner at a time, and `sdk/go/lib/own` is how
that is said in code. `own.Wrap` takes a `net.Conn` and gives an `*own.Conn`,
which is a `net.Conn` too, so it passes through the signatures that only do
I/O. `Wrap` of an `*own.Conn` panics. A function that adopts a connection
takes an `*own.Conn`, and its caller passes `c.Keep()`. A second `Keep` of one
handle panics too. A socket whose descriptor was handed to another process is
never held as an `own.Conn`: `Close` and `Interrupt` shut the socket down for
every process that shares it.

- A connection is closed only by a deferred `CloseUnlessKept` in the function
  that holds it, by the `Close` method of the type that stores it, or by
  `own.Pipe`. Everyone else that needs it to stop (a context, a membership
  or grant watch, a link going down) calls `Interrupt`, which wakes blocked
  I/O for good and frees nothing.
- Deadlines are set by `Step`, which also decides, in one place, that a step
  that ended as its context did has failed. A `Step` that times out
  interrupts the connection: the protocol is in an unknown state, possibly
  half way through a frame.
- A callee keeps a connection with `Keep`, after its last check that can
  fail, and stores or passes on the handle `Keep` returned. Keeping is how a
  refusing callee still closes what it was handed.
- Something to run when the connection closes is `OnClose`, not a wrapper
  type. TLS is `Layer`. Bytes read past a message are `Unread`, not a wrapper.
- A connection that was interrupted fails with `own.ErrInterrupted`, never
  with `io.EOF`.
- Copying between two connections is `own.Pipe(ctx, a, b)`: it owns both,
  passes half closes on, aborts both on an error, and copies between the
  underlying views, so on Linux a copy between two sockets, both TCP or unix
  stream and at least one of them TCP, is still spliced by the kernel (Go
  splices only there; through TLS, a `net.Pipe` or a handed over socket the bytes pass
  through user space). A copy through `*own.Conn` in `io.Copy` is not: `Conn` has no `WriteTo` or
  `ReadFrom` on purpose, since a kernel splice would not see an interrupt
  (an interrupted socket reads as a clean end) or bytes put back by `Unread`.
  `NetConn()` is the socket itself, for `sdk/go/lib/handover` only.

`go run ./scripts/testlint` enforces the parts that can be seen without
types (rules `deadline`, `afterfunc`, `embed` and `wrap`: a deadline set on a
connection, a `context.AfterFunc`, a struct that embeds a connection, and
`own.Wrap` of a function's `net.Conn` parameter) in `internal/`, `sdk/go/` and
`cmd/warren`. None of them has a baseline: every migrated site is fixed, and
a new one fails. A deliberate exception, such as a deadline that cuts only
the write half of a connection that is still being read, carries
`// own:ok <reason>` on the line. (The baseline file holds only the sites of
the `testgo` rule, which only shrinks.) Tests of a connection kind run
`conntest.Conformance` on it, and a package that opens connections runs
`conntest.Leaks` in its `TestMain`.

Keep to the existing style: plain Go with short comments that say why. Report
security problems as described in SECURITY.md, not as issues.
