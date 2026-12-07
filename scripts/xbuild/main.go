// Command xbuild builds every package of every module of internal/modules
// for each platform Warren supports, cgo-free, and fails if any target does
// not build. Run it from the repository root: go run ./scripts/xbuild
package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/warren-mesh/warren-mesh/internal/modules"
)

func main() {
	failed := 0
	for _, t := range modules.Platforms {
		goos, goarch, _ := strings.Cut(t, "/")
		ok := true
		for _, m := range modules.Repo.Modules {
			// -o os.DevNull: a module with one main package writes no binary into its directory.
			cmd := exec.Command("go", "build", "-o", os.DevNull, "./...")
			cmd.Dir = filepath.FromSlash(m.Dir)
			cmd.Env = append(os.Environ(), "GOWORK=off", "CGO_ENABLED=0", "GOOS="+goos, "GOARCH="+goarch)
			cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
			if err := cmd.Run(); err != nil {
				fmt.Printf("FAIL %s (module %s)\n", t, m.Dir)
				ok = false
			}
		}
		if !ok {
			failed++
			continue
		}
		fmt.Printf("ok   %s\n", t)
	}
	if failed > 0 {
		os.Exit(1)
	}
}
