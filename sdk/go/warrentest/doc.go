// Package warrentest is for the tests of a program that runs on Warren. It
// gives a test a directory of Warren binaries (Bins) and a small mesh of real
// Warren nodes on the test host (NewMesh), so the program is tested against
// the real thing and not a fake.
//
// The binaries are prebuilt: Warren owns how the set is produced, with
//
//	GOTOOLCHAIN=go1.26.11 go run ./scripts/devbins -o <dir>
//
// run in a Warren checkout, and the test names the directory in
// WARREN_TEST_BIN. Without it a test that calls Bins or NewMesh skips, with
// that command in the message; with WARREN_TEST_REQUIRE=1 it fails instead,
// so a CI job cannot go green by skipping. The package imports only the
// standard library and this SDK module, so a project that uses it needs
// nothing more of Warren in its go.mod than sdk/go.
//
// A node of NewMesh has its own scratch HOME, XDG, state, runtime and library
// directories under a short path (a unix socket path is limited to 107
// bytes), listens on a free loopback TCP port, and runs the exec supervisor
// started by the test. Everything the mesh started is stopped when the test
// ends. It reads and writes nothing of the host's own Warren.
//
// A pinned release download, checksum verified and cached, will replace the
// checkout step once Warren has releases; it is tracked as TST-5 in Warren's
// follow-ups. A CI setup action (warren-mesh/setup-warren, a repository of its
// own) is planned alongside it.
//
// This package is outside the SDK's compatibility promise until Warren has a
// release; it may change in any release.
package warrentest
