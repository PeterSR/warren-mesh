// Package meshtest is for the tests of a program that runs on Warren. It
// gives a test a directory of Warren binaries (Bins) and a small mesh of real
// Warren nodes on the test host (New), so the program is tested against the
// real thing and not a fake.
//
// The binaries are prebuilt, and Warren owns how the set is produced: in a
// Warren checkout,
//
//	go run ./scripts/devbins -o /absolute/path/to/bin
//
// builds warren and every released plugin of Warren's module registry, with
// the Go Warren releases with. The test names the directory in
// WARREN_TEST_BIN (an absolute path, since go test runs each package in its
// own directory). Without it a test that calls Bins or New skips, with that
// command in the message; with WARREN_TEST_REQUIRE=1 it fails instead, so a CI
// job cannot go green by skipping. Bins also fails, naming WARREN_TEST_BIN,
// when the directory is not a complete devbins output.
//
// The package imports only the standard library, this SDK module and
// golang.org/x/sys (which the SDK already requires), so a project that uses it
// needs nothing more of Warren in its go.mod than sdk/go
// (which has no module tag yet, so a replace onto a checkout's sdk/go, see
// docs/testing-with-warren.md).
//
// A node of New has its own scratch HOME, XDG, state, runtime and library
// directories under a short path (a unix socket path is limited to 107
// bytes), and runs the exec supervisor started by the test. Its TCP link
// listens on a loopback port the system chose, and its WireGuard link on an
// ephemeral UDP port (on all addresses, as the link does). It reads and writes
// nothing of the host's own Warren and binds none of its ports. A mesh of two
// nodes takes about 330 MB under the scratch root, since every node has its own
// copy of the binaries, and the root is under TMPDIR or, when the mesh name
// does not leave room there, under /tmp, which is often memory.
//
// Everything New started is stopped when the test ends: the supervisors are
// asked to stop, and every process that runs from under the scratch root (by
// its executable, or, for a Program that is a script, by the node directories
// in its environment) is killed. A test binary that is killed, or that panics on
// its timeout, cannot run cleanups, so every scratch root records its owner
// (the test's process id and start time, its PID namespace and the boot), and
// the next New of any test binary of the same user in the same namespace and
// boot sweeps the roots whose owner is gone the same way. Roots of other
// namespaces and boots cannot be judged from here and are left alone until
// they are a day old, and then removed without a kill.
//
// What is still missing, for after the first release that carries it: an
// sdk/go module tag and a binary set among the release assets, so that a pinned
// download (checksum verified, cached) can replace the checkout step, and a CI
// setup action (warren-mesh/setup-warren, a repository of its own) that
// installs that set.
//
// This package is outside the SDK's compatibility promise until it has been
// released; it may change in any release.
package meshtest
