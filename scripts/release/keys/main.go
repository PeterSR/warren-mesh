// Command keys prints the release public keys a release trusts, comma
// separated, for WARREN_RELEASE_KEYS (the -X value .goreleaser.yaml injects
// into warren).
//
//	VARS_JSON='{"WARREN_RELEASE_TRUSTED_INDEXES":"1,2","WARREN_RELEASE_PUBLIC_KEY_1":"RW...",...}' \
//	  go run ./scripts/release/keys [--signing-index N] [--check WARREN]
//
// VARS_JSON holds the repository variables (the workflow passes
// toJSON(vars)). WARREN_RELEASE_TRUSTED_INDEXES lists key numbers, such as
// "1,2"; each selects WARREN_RELEASE_PUBLIC_KEY_<n>, a minisign public key
// line or an ed25519:<base64url> key. With --signing-index, that number must
// be among the trusted ones: a release must trust the key that signs it. With
// --check, the program prints nothing and instead checks that the warren
// binary given trusts exactly these keys (`warren preset keys`).
//
// Every value is checked as a whole string against a strict character set and
// pattern before it is used, since the result is written to $GITHUB_ENV and
// passed to the linker: a value with a newline, a carriage return, a space or
// any other character outside the set is refused. The logic and its tests are
// in scripts/release/internal/release.
package main

import (
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/warren-mesh/warren-mesh/scripts/release/internal/release"
)

func main() {
	os.Exit(run(os.Args[1:], os.Getenv, os.Stdout, os.Stderr))
}

func run(args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	fail := func(format string, a ...any) int {
		fmt.Fprintf(stderr, format+"\n", a...)
		return 1
	}
	var signing *string
	check := ""
	for i := 0; i < len(args); {
		switch args[i] {
		case "--signing-index":
			if i+1 >= len(args) {
				return fail("--signing-index needs a value")
			}
			signing = &args[i+1]
			i += 2
		case "--check":
			if i+1 >= len(args) {
				return fail("--check needs a warren binary")
			}
			check = args[i+1]
			i += 2
		default:
			fmt.Fprintln(stderr, "usage: go run ./scripts/release/keys [--signing-index N] [--check WARREN]")
			return 2
		}
	}
	vars := getenv("VARS_JSON")
	if vars == "" {
		return fail("VARS_JSON must hold the repository variables as JSON")
	}
	keys, err := release.TrustedKeys(vars, signing)
	if err != nil {
		return fail("%v", err)
	}
	if check != "" {
		if err := release.CheckWarren(check, keys); err != nil {
			return fail("%v", err)
		}
		return 0
	}
	fmt.Fprintln(stdout, strings.Join(keys, ","))
	return 0
}
