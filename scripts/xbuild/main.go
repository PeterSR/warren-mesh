// Command xbuild builds every package for each platform Warren supports,
// cgo-free, and fails if any target does not build. Run it from the module
// root: go run ./scripts/xbuild
package main

import (
	"fmt"
	"os"
	"os/exec"
	"strings"
)

var targets = []string{
	"linux/amd64", "linux/arm64",
	"darwin/amd64", "darwin/arm64",
	"windows/amd64", "windows/arm64",
}

func main() {
	failed := 0
	for _, t := range targets {
		goos, goarch, _ := strings.Cut(t, "/")
		cmd := exec.Command("go", "build", "./...")
		cmd.Env = append(os.Environ(), "CGO_ENABLED=0", "GOOS="+goos, "GOARCH="+goarch)
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		if err := cmd.Run(); err != nil {
			fmt.Printf("FAIL %s\n", t)
			failed++
			continue
		}
		fmt.Printf("ok   %s\n", t)
	}
	if failed > 0 {
		os.Exit(1)
	}
}
