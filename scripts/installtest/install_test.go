// Package installtest runs site/install.sh against a local fake release.
package installtest

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"
)

// install runs the install script with args against a fake release whose
// warren records its arguments, and returns the script's temp parent
// directory and the recorded arguments.
func install(t *testing.T, args ...string) (tmp, ran string) {
	t.Helper()
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		t.Skip("the install script is for Linux and macOS")
	}
	if _, err := exec.LookPath("cosign"); err == nil {
		t.Skip("cosign is installed: the fake release has no signature")
	}
	_, curl := exec.LookPath("curl")
	_, wget := exec.LookPath("wget")
	if curl != nil && wget != nil {
		t.Skip("needs curl or wget")
	}
	arch := runtime.GOARCH
	if arch != "amd64" && arch != "arm64" {
		t.Skip("no release build for " + arch)
	}
	dir := t.TempDir()
	release, tmp := filepath.Join(dir, "release"), filepath.Join(dir, "tmp")
	for _, d := range []string{release, tmp} {
		if err := os.Mkdir(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	out := filepath.Join(dir, "ran")
	name := "warren-" + runtime.GOOS + "-" + arch
	bin := []byte("#!/bin/sh\nif [ \"$1\" = version ]; then echo v0.0.0; exit 0; fi\necho \"$*\" > '" + out + "'\n")
	if err := os.WriteFile(filepath.Join(release, name), bin, 0o755); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(bin)
	if err := os.WriteFile(filepath.Join(release, "checksums.txt"), []byte(hex.EncodeToString(sum[:])+"  "+name+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	script, err := filepath.Abs(filepath.Join("..", "..", "site", "install.sh"))
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("sh", append([]string{script}, args...)...)
	// The caller's XDG_* variables would send the script's state outside the
	// scratch directory, so they are dropped, as the command tests do.
	var env []string
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "XDG_") {
			env = append(env, kv)
		}
	}
	cmd.Env = append(env, "TMPDIR="+tmp, "HOME="+dir, "WARREN_BIN_DIR="+filepath.Join(dir, "bin"),
		"WARREN_BASE_URL=file://"+release, "WARREN_REQUIRE_SIGNATURE=")
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("install.sh: %v\n%s", err, b)
	}
	b, _ := os.ReadFile(out)
	return tmp, strings.TrimSpace(string(b))
}

func entries(t *testing.T, dir string) []string {
	t.Helper()
	es, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range es {
		names = append(names, e.Name())
	}
	return names
}

// The script leaves no temp directory behind, also when it ends by
// exec'ing warren node install, which skips its EXIT trap.
func TestInstallCleansUp(t *testing.T) {
	for name, args := range map[string][]string{"no arguments": nil, "with arguments": {"--node", "laptop"}} {
		t.Run(name, func(t *testing.T) {
			tmp, ran := install(t, args...)
			// The command the script runs is read from the script; the
			// command line's own test checks that it exists.
			if want := strings.TrimSpace(scriptCommand(t) + " " + strings.Join(args, " ")); args != nil && ran != want {
				t.Fatalf("warren ran with %q, want %q", ran, want)
			}
			if left := entries(t, tmp); len(left) != 0 {
				t.Fatalf("left behind in TMPDIR: %v", left)
			}
		})
	}
}

// scriptCommand is the words the script passes to warren before the user's
// arguments, read from its exec line.
func scriptCommand(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "..", "site", "install.sh"))
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`exec "\$bin_dir/warren" (.*) "\$@"`).FindSubmatch(b)
	if m == nil {
		t.Fatal("install.sh has no exec line for warren")
	}
	return string(m[1])
}
