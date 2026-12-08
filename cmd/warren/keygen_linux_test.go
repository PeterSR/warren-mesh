package main

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// cli runs the test binary as `warren args...`.
func cli(t *testing.T, args ...string) (string, error) {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(exe, args...)
	cmd.Env = scratchEnv(t.TempDir(), "WARREN_TEST_CLI=1")
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	err = cmd.Run()
	return out.String(), err
}

// keygen keeps the trust key next to the private key, and never replaces
// an existing key file, which may be the only copy of a release key.
func TestKeygenWritesTheTrustKeyAndReplacesNothing(t *testing.T) {
	key := filepath.Join(t.TempDir(), "dev.key")
	out, err := cli(t, "preset", "keygen", "--out", key)
	if err != nil {
		t.Fatalf("keygen: %v %s", err, out)
	}
	pub, err := os.ReadFile(key + ".pub")
	if err != nil || !strings.HasPrefix(string(pub), "ed25519:") || !strings.Contains(out, strings.TrimSpace(string(pub))) {
		t.Fatalf("trust key file %q %v, output %s", pub, err, out)
	}
	if fi, err := os.Stat(key); err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("private key: %v %v", fi, err)
	}
	priv, _ := os.ReadFile(key)
	if out, err := cli(t, "preset", "keygen", "--out", key); err == nil || !strings.Contains(out, "exists") {
		t.Fatalf("second keygen: %v %s, want a refusal", err, out)
	}
	if again, _ := os.ReadFile(key); !bytes.Equal(again, priv) {
		t.Fatal("the private key was replaced")
	}
	os.Remove(key)
	if out, err := cli(t, "preset", "keygen", "--out", key); err == nil || !strings.Contains(out, ".pub exists") {
		t.Fatalf("keygen over a leftover .pub: %v %s, want a refusal", err, out)
	}
}
