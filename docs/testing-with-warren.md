# Testing a program against a real Warren

A program that runs on Warren (a Service, a plugin, a tool that drives the
CLI) is best tested against real nodes. `sdk/go/warrentest` gives a Go test a
directory of Warren binaries and a small mesh of real nodes on the test host.
Your `go.mod` needs `sdk/go` and nothing else of Warren: no root module, no
plugin modules, no gVisor or WireGuard in your `go.sum`.

Warren owns how the binaries are made. In a Warren checkout, with the Go that
Warren releases with (one plugin is built on it only):

```sh
GOTOOLCHAIN=go1.26.11 go run ./scripts/devbins -o /path/to/bin
```

This builds `warren` and every released plugin of the module registry
(`internal/modules`) for the host into `/path/to/bin`. A plugin added to the
registry is built without a change to the script, and a test that does not
name the plugin list picks it up.

Point your tests at it:

| Variable | Meaning |
|---|---|
| `WARREN_TEST_BIN` | the directory above. Checked: it must hold a `warren` that runs `version` |
| `WARREN_TEST_REQUIRE=1` | an unset `WARREN_TEST_BIN` fails the test instead of skipping it; set it in CI so the job cannot pass by skipping |

With neither set a test skips, and the message gives the `devbins` command.

## A test

```go
func TestRelayOnTwoNodes(t *testing.T) {
	// Skips (or fails) when there are no binaries. Extra puts your own
	// binary beside Warren's, on every node's PATH.
	m := warrentest.NewMesh(t, warrentest.Options{Nodes: 2, Extra: []string{myBinary}})

	for _, n := range m.Nodes {
		if err := n.Apply(manifestFor(n)); err != nil {
			t.Fatal(err)
		}
	}
	st := m.Nodes[0].WaitStatus(func(s warrentest.Status) bool {
		return s.Program("myprog") == "running"
	})
	_ = st
	out, err := m.Nodes[0].Run([]string{"XDG_RUNTIME_DIR=" + m.Nodes[0].Dir() + "/x"}, "myprog", "status")
	// ...
}
```

`NewMesh` returns when every node is active and sees the others. Each node
has its own scratch HOME, XDG, state, runtime and library directories under a
short path (a unix socket path is limited to 107 bytes), a free loopback TCP
port, and a supervisor the test started. When the test ends the supervisors
are stopped, anything left under the scratch directory is killed, and the
directory is removed. Nothing of the host's own Warren is read or written.

`Node.Warren(args...)` runs the CLI with the node's environment,
`Node.Run(extraEnv, prog, args...)` runs any program in it, `Apply`,
`StatusJSON` and `WaitStatus` cover the common steps, and `Eventually` polls a
condition of your own.

`NewMesh` runs on Linux. `Bins` works anywhere that Warren builds.

## Later

A pinned release download, checksum verified and cached in place of the
checkout step, comes once Warren has releases. A CI setup action
(`warren-mesh/setup-warren`, a repository of its own) is planned alongside it.
