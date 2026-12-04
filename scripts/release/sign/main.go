// Command sign builds and signs a release's presets and per-platform release
// bundles from its binaries, then verifies every signature with the release's
// own warren and the keys built into it.
//
//	go run ./scripts/release/sign WARREN BINARIES VERSION KEYFILE OUT
//
//	WARREN    a warren binary for this machine, from the release itself: it
//	          signs, and its built-in release keys verify the result, so a
//	          signing key the release does not trust fails here
//	BINARIES  the release binaries, named <binary>-<os>-<arch>[.exe]
//	VERSION   the release version, without a leading v
//	KEYFILE   the minisign private key (unencrypted, mode 0600); it is only
//	          passed on as a path, never printed, and never in a child's
//	          environment
//	OUT       where the presets (<preset>-<os>-<arch>.yaml and .minisig) and
//	          bundles (warren-<version>-<os>-<arch>.tar.gz and .minisig) go
//
// The signing job of .github/workflows/release.yml and
// scripts/release/dryrun run it.
package main

import (
	"fmt"
	"io"
	"os"

	"github.com/warren-mesh/warren-mesh/scripts/release/internal/release"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) != 5 {
		fmt.Fprintln(stderr, "usage: go run ./scripts/release/sign WARREN BINARIES VERSION KEYFILE OUT")
		return 2
	}
	err := release.Sign(release.SignOptions{
		Warren: args[0], Binaries: args[1], Version: args[2], KeyFile: args[3], Out: args[4],
		Stdout: stdout, Stderr: stderr,
	})
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}
