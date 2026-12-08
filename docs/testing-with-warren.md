# Testing a program against a real Warren

A program that runs on Warren (a Service, a plugin, a tool that drives the
CLI) is best tested against real nodes. `sdk/go/meshtest` gives a Go test a
directory of Warren binaries and a small mesh of real nodes on the test host.
Your `go.mod` needs `sdk/go` and nothing else of Warren: no root module, no
plugin modules, no gVisor or WireGuard in your `go.sum`. The package is
outside the SDK's compatibility promise until it has been released.

## Wiring it in

`sdk/go` has no module tag yet, so point your `go.mod` at a Warren checkout:

```
require github.com/warren-mesh/warren-mesh/sdk/go v0.0.0-00010101000000-000000000000

replace github.com/warren-mesh/warren-mesh/sdk/go => /path/to/warren-mesh/sdk/go
```

Warren owns how the binaries are made. In that checkout:

```sh
go run ./scripts/devbins -o /absolute/path/to/bin
```

This builds `warren` and every released plugin of the module registry
(`internal/modules`) for the host into the directory, with the Go that Warren
releases with (devbins sets the toolchain itself, and refuses before building
anything if that Go is not available). A plugin added to the registry is built
without a change to the script, and a test that does not name the plugin list
picks it up. The directory is built beside the target and renamed into place,
so a failed run leaves no partial set, and `devbins.json` in it lists what was
built, with the commit of the checkout. The binaries are built with cgo off, as
Warren's releases are, and each one's build information is checked afterwards:
its Go must be the release Go. Running the command again replaces the
directory.

Point your tests at it:

| Variable | Meaning |
|---|---|
| `WARREN_TEST_BIN` | the directory above, as an **absolute path** (`go test` runs each package in its own directory, so a relative path would mean a different place per package). Checked: it must be a complete devbins output whose `warren` runs `version` |
| `WARREN_TEST_REQUIRE=1` | an unset `WARREN_TEST_BIN` fails the test instead of skipping it; set it in CI so the job cannot pass by skipping. Only exactly `1` counts |

With neither set a test skips, and the message gives the `devbins` command. A
`WARREN_TEST_BIN` that is set but is not a complete directory always fails,
naming the variable.

## A test

```go
func TestRelayOnTwoNodes(t *testing.T) {
	// Skips (or fails) when there are no binaries. Extra puts your own
	// binary beside Warren's, on every node's PATH.
	m := meshtest.New(t, meshtest.Options{Nodes: 2, Extra: []string{myBinary}})

	// A bound on the commands that run for a while, so a hang ends the test.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	for _, n := range m.Nodes() {
		// Each node on this one host needs its own XDG_RUNTIME_DIR if your
		// program uses it, and the directory must exist.
		xdg := filepath.Join(n.Dir(), "x")
		if err := os.MkdirAll(xdg, 0o700); err != nil {
			t.Fatal(err)
		}
		// A bare name is looked up in the node's PATH, artifacts first, so this
		// is the copy of your binary that Extra put there. Only its standard
		// output is the manifest, so use Command and Output, not Run.
		cmd := n.Command(ctx, filepath.Base(myBinary), "warren-service")
		cmd.Env = append(cmd.Env, "XDG_RUNTIME_DIR="+xdg)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		out, err := cmd.Output()
		if err != nil {
			t.Fatalf("%v\n%s", err, stderr.Bytes())
		}
		if err := n.Apply(string(out)); err != nil {
			t.Fatal(err)
		}
	}
	m.Nodes()[0].WaitProgram(t, filepath.Base(myBinary), "running")
}
```

This code is `ExampleNew` of `sdk/go/meshtest`, compiled with the package, so it cannot go out of date.

`New` returns when every node is active and sees the others. Each node has its
own scratch HOME, XDG, state, runtime and library directories under a short
path (a unix socket path is limited to 107 bytes, and the mesh name counts: a
name that does not fit anywhere is reported), a loopback TCP port the system
chose for the TCP link, an ephemeral UDP port for the WireGuard link (on all
addresses, as that link does), and a supervisor the test started. Nothing of the
host's own Warren is read or
written, and none of its ports (7779, 7782) are bound.

`Node.Warren(args...)` runs the CLI with the node's environment and
`Node.Run(extraEnv, name, args...)` runs any program in it, for at most two
minutes, and returns standard output and standard error mixed. A bare name is
looked up in the node's PATH, which is the artifacts directory followed by the
PATH your test had when `New` ran (so a tool a Program needs from the host is
found). A name the artifacts hold is therefore always the scratch copy:
`warren`, and your `Extra` binary, which is how to be sure a name is the
program under test. A name they lack falls through to the host's PATH, and a name
found nowhere fails with an error that names the node's PATH. A `PATH` in
`extraEnv` replaces it, for the program and for the lookup.
`Node.Command(ctx, name, args...)` returns the `exec.Cmd`, with the same lookup
and the node's environment, for a server that stays up, a streamed output, the
standard output alone (what a manifest to `Apply` should be: a warning on
standard error would otherwise be part of it) or a command in the background. `Apply`,
`StatusJSON`, `WaitProgram` and `Logs` cover the common steps. A wait that
fails takes the `t` of the test that calls it, so a subtest can wait on a mesh
its parent made. Waits honour `WARREN_TEST_TIMEOUT_SCALE`, and for your own
conditions `sdk/go/testkit/testwait` is the helper.

## Cleanup

When the test ends the supervisors are stopped, every process that runs from
under the scratch directory is killed (by its executable, or, for a Program
that is a script, by the node directories in its environment), and the
directory is removed. A test binary that is killed or that panics on its timeout cannot run
cleanups, so each scratch root has an owner file that the test holds locked for
as long as the mesh lives, and the next `New` by the same user sweeps the roots
whose lock it can take: it kills the processes that run from under them and
removes them. The lock is the kernel's and ends with the process, so a test in
a container or another PID namespace that shares the temporary directory is
never taken for dead, however long it runs. This needs a temporary directory on
a file system with working locks (not one shared between machines). When no directory can hold a root, the
error lists why each candidate was refused. Roots are under
`$TMPDIR/mt<uid>`, or `/tmp/mt<uid>` when the name does not fit there.

A mesh of two nodes takes about 330 MB under its root, because every node has
its own copy of the binaries. When the root is under `/tmp` that may be memory
(tmpfs), so keep the number of parallel meshes in mind.

`New` runs on Linux (it skips elsewhere). `Bins` works anywhere that Warren
builds.

## Later

Warren has releases (v0.1.0, v0.1.1), but a release carries no `sdk/go` module
tag and no set of binaries for tests among its assets. When it does, a pinned
download (checksum verified, cached) replaces the checkout step, and a CI setup
action (`warren-mesh/setup-warren`, a repository of its own) installs that set
in a workflow.
