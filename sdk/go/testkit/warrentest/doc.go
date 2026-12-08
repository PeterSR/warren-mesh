// Package warrentest is the harness for Warren's tests. This root package
// holds the sandbox for tests that start processes: Main, the TestMain of
// every test package, which runs a test binary's child modes (Dispatch and
// Helper) and refuses a child that lost its mode; Self and Command, which
// start the test binary as a helper.
//
// It imports only the standard library, lib packages and the other members
// of the set test files of every package may use (scripts/layerlint
// enforces it), so a plugin's tests can use it too.
//
// This package is shared by Warren and the SDK and is outside the SDK's compatibility promise; it may change in any release.
package warrentest
