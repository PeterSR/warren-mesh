// Command modules is the repository's multi-module tool. It runs any go
// command across the modules of internal/modules, runs the pinned linters per
// module, builds the registry's binaries, generates the build list of
// .goreleaser.yaml, checks every go.mod against the repository's rules and
// moves packages. Run it from the repository root:
//
//	go run ./scripts/modules list [-kind core|api|plugin]
//	go run ./scripts/modules binaries [-released]
//	go run ./scripts/modules [-goos os] [-goarch arch] go <go args> [-- <package patterns>]
//	go run ./scripts/modules [-goos os] [-goarch arch] tool <name> <args> [-- <package patterns>]
//	go run ./scripts/modules build -o <dir> [-trimpath] [-buildvcs=false] [-ldflags s] [-goos o -goarch a] [names...]
//	go run ./scripts/modules gen [-check]
//	go run ./scripts/modules mv <old> <new>
//	go run ./scripts/modules release-prep <version>
//	go run ./scripts/modules release-check <tag>
//	go run ./scripts/modules standalone <version>
//
// Every child runs with GOWORK=off from the module's directory. Progress
// headers go to standard error, so the output of list, binaries and go list
// can be piped. A command continues across modules and exits non-zero if any
// module failed.
package main

import (
	"fmt"
	"io"
	"os"

	"github.com/warren-mesh/warren-mesh/internal/modules"
)

func main() {
	root, err := modules.RepoRoot()
	if err != nil {
		fmt.Fprintln(os.Stderr, "modules:", err)
		os.Exit(1)
	}
	t := &tool{reg: modules.Repo, root: root, stdout: os.Stdout, stderr: os.Stderr}
	if err := t.run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "modules:", err)
		os.Exit(1)
	}
}

// tool is the command line with its registry and streams. Only main passes
// modules.Repo; tests pass their own registry and root.
type tool struct {
	reg            modules.Registry
	root           string
	stdout, stderr io.Writer
	goos, goarch   string
	version        string // go env GOVERSION, read once
}

func (t *tool) run(args []string) error {
	for len(args) >= 2 && (args[0] == "-goos" || args[0] == "-goarch") {
		if args[0] == "-goos" {
			t.goos = args[1]
		} else {
			t.goarch = args[1]
		}
		args = args[2:]
	}
	if len(args) == 0 {
		return fmt.Errorf("no command (list, binaries, go, tool, build, gen, mv, release-prep, release-check, standalone)")
	}
	cmd, rest := args[0], args[1:]
	switch cmd {
	case "list":
		return t.list(rest)
	case "binaries":
		return t.binaries(rest)
	case "go":
		return t.goCmd(rest)
	case "tool":
		return t.toolCmd(rest)
	case "build":
		return t.build(rest)
	case "gen":
		return t.gen(rest)
	case "release-prep":
		return t.releasePrep(rest)
	case "release-check":
		return t.releaseCheck(rest)
	case "standalone":
		return t.standalone(rest)
	case "mv":
		if len(rest) != 2 {
			return fmt.Errorf("usage: mv <old> <new>")
		}
		return mv(t.root, rest[0], rest[1], t.stdout)
	}
	return fmt.Errorf("unknown command %q", cmd)
}
