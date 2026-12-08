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
// The package imports only the standard library and this SDK module, so a
// project that uses it needs nothing more of Warren in its go.mod than sdk/go
// (which has no module tag yet, so a replace onto a checkout's sdk/go, see
// docs/testing-with-warren.md).
//
// A node of New has its own scratch HOME, XDG, state, runtime and library
// directories under a short path (a unix socket path is limited to 107
// bytes), listens on loopback and on ephemeral ports (the TCP link and the
// WireGuard link both), and runs the exec supervisor started by the test. It
// reads and writes nothing of the host's own Warren and binds none of its
// ports.
//
// Everything New started is stopped when the test ends. A test binary that is
// killed, or that panics on its timeout, cannot run cleanups, so every scratch
// root records its owner (the test's process id and start time), and the next
// New of any test binary of the same user sweeps the roots whose owner is
// gone: it kills the processes that run from under the root and removes it.
//
// What is still missing, for after the first release that carries it: an
// sdk/go module tag and a binary set among the release assets, so that a pinned
// download (checksum verified, cached) can replace the checkout step, and a CI
// setup action (warren-mesh/setup-warren, a repository of its own) that
// installs that set. The download is tracked as TST-5 in Warren's follow-ups.
//
// This package is outside the SDK's compatibility promise until it has been
// released; it may change in any release.
package meshtest
