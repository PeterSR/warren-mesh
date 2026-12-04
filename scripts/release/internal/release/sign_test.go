package release

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/bundle"
)

func TestValidVersion(t *testing.T) {
	for _, v := range []string{"0.1.0", "1.2.3", "10.20.30", "0.1.0-rc.1", "1.0.0-alpha-1.x", "1.0.0-0"} {
		if !ValidVersion(v) {
			t.Errorf("%q refused", v)
		}
	}
	for _, v := range []string{"", "v1.2.3", "1.2", "1.2.3.4", "1.2.3-", "1.2.3+build", "1.2.3-rc 1", "1.2.3\n", "1.2.3-rc.1\n", "a.b.c", "1.2.3-rc/1", "../1.2.3"} {
		if ValidVersion(v) {
			t.Errorf("%q accepted", v)
		}
	}
}

func TestSignRefusesBadVersion(t *testing.T) {
	out := filepath.Join(t.TempDir(), "out")
	err := Sign(SignOptions{Warren: "/nonexistent", Binaries: t.TempDir(), Version: "v1.0.0", KeyFile: "k", Out: out})
	if err == nil || !strings.Contains(err.Error(), "is not a release version") {
		t.Fatalf("err = %v", err)
	}
	if _, err := os.Stat(out); err == nil {
		t.Fatal("made the output directory before checking the version")
	}
}

func TestSignFailsWithoutWarren(t *testing.T) {
	err := Sign(SignOptions{Warren: filepath.Join(t.TempDir(), "none"), Binaries: t.TempDir(), Version: "1.0.0", KeyFile: "k", Out: t.TempDir(), Stderr: &bytes.Buffer{}})
	if err == nil {
		t.Fatal("signed without a warren binary")
	}
}

func TestChildEnvDropsSecrets(t *testing.T) {
	in := []string{"PATH=/bin", "RELEASE_KEY=secret", "VARS_JSON={}", "WARREN_LIB_DIR=/elsewhere", "HOME=/h", "RELEASE_KEY_2=kept"}
	got := childEnv(in)
	want := []string{"PATH=/bin", "HOME=/h", "RELEASE_KEY_2=kept"}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestCopyFileKeepsMode(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "src")
	if err := os.WriteFile(src, []byte("data"), 0o755); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(dir, "dst")
	if err := copyFile(src, dst); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(dst)
	if err != nil || fi.Mode().Perm()&0o100 == 0 {
		t.Fatalf("mode %v, err %v", fi.Mode(), err)
	}
	if b, _ := os.ReadFile(dst); string(b) != "data" {
		t.Fatalf("content %q", b)
	}
	if err := copyFile(filepath.Join(dir, "none"), filepath.Join(dir, "x")); err == nil {
		t.Fatal("copied a missing file")
	}
}

// moduleRoot is the repository root, where the programs to build live.
func moduleRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", "..", "..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, "go.mod")); err != nil {
		t.Fatal(err)
	}
	return root
}

// buildWarren builds warren for this machine with the given release keys
// built in, the way goreleaser does.
func buildWarren(t *testing.T, root, out string, keys ...string) {
	t.Helper()
	ldflags := "-X github.com/warren-mesh/warren-mesh/internal/bundle.trustedReleaseKeys=" + strings.Join(keys, ",")
	cmd := exec.Command("go", "build", "-ldflags", ldflags, "-o", out, "./cmd/warren")
	cmd.Dir = root
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, b)
	}
}

func writeKey(t *testing.T, dir, name string) (public, file string) {
	t.Helper()
	pub, priv, err := bundle.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	file = filepath.Join(dir, name)
	if err := os.WriteFile(file, priv, 0o600); err != nil {
		t.Fatal(err)
	}
	return pub, file
}

// TestSignEndToEnd signs a release made of a freshly built warren (and
// placeholder files for the other binaries) with a throwaway key, and checks
// the files, their verification, and that an untrusted key is refused.
func TestSignEndToEnd(t *testing.T) {
	if testing.Short() {
		t.Skip("builds warren")
	}
	root := moduleRoot(t)
	dir := t.TempDir()
	pubTrusted, keyTrusted := writeKey(t, dir, "trusted.key")
	pubOther, _ := writeKey(t, dir, "other.key")
	_, keyUntrusted := writeKey(t, dir, "untrusted.key")

	warren := filepath.Join(dir, "warren-host")
	buildWarren(t, root, warren, pubTrusted, pubOther)

	bins := filepath.Join(dir, "bins")
	if err := os.MkdirAll(bins, 0o755); err != nil {
		t.Fatal(err)
	}
	host := runtime.GOOS + "-" + runtime.GOARCH
	hostWarren, err := os.ReadFile(warren)
	if err != nil {
		t.Fatal(err)
	}
	for _, arch := range []string{"amd64", "arm64"} {
		for _, goos := range []string{"linux", "darwin", "windows"} {
			for _, name := range binaries {
				content := []byte("placeholder " + name + " " + goos + " " + arch)
				if name == "warren" && goos+"-"+arch == host {
					content = hostWarren
				}
				file := filepath.Join(bins, name+"-"+goos+"-"+arch+ext(goos))
				if err := os.WriteFile(file, content, 0o755); err != nil {
					t.Fatal(err)
				}
			}
		}
	}

	out := filepath.Join(dir, "out")
	var stdout, stderr bytes.Buffer
	err = Sign(SignOptions{Warren: warren, Binaries: bins, Version: "1.2.3-rc.1", KeyFile: keyTrusted, Out: out, Stdout: &stdout, Stderr: &stderr})
	if err != nil {
		t.Fatalf("Sign: %v\nstdout: %s\nstderr: %s", err, stdout.String(), stderr.String())
	}

	var want []string
	for _, arch := range []string{"amd64", "arm64"} {
		for _, goos := range []string{"linux", "darwin", "windows"} {
			want = append(want, "minimal-"+goos+"-"+arch+".yaml", "warren-1.2.3-rc.1-"+goos+"-"+arch+".tar.gz")
		}
		want = append(want,
			"linux-systemd-linux-"+arch+".yaml", "linux-exec-linux-"+arch+".yaml",
			"darwin-exec-darwin-"+arch+".yaml", "windows-exec-windows-"+arch+".yaml")
	}
	for _, f := range slices.Clone(want) {
		want = append(want, f+".minisig")
	}
	slices.Sort(want)
	entries, err := os.ReadDir(out)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, e := range entries {
		got = append(got, e.Name())
	}
	if !slices.Equal(got, want) {
		t.Fatalf("output files:\n got %v\nwant %v", got, want)
	}

	// Verify again outside Sign, with the built-in keys only.
	for _, c := range [][]string{
		{"preset", "verify", "--name", "linux-exec", "--platform", "linux/amd64", "--version", "1.2.3-rc.1", filepath.Join(out, "linux-exec-linux-amd64.yaml")},
		{"bundle", "verify", "--name", "windows-exec", "--platform", "windows/arm64", "--version", "1.2.3-rc.1", filepath.Join(out, "warren-1.2.3-rc.1-windows-arm64.tar.gz")},
	} {
		cmd := exec.Command(warren, c...)
		if b, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v: %v\n%s", c, err, b)
		}
	}

	// A key the release does not trust fails the verification.
	stderr.Reset()
	err = Sign(SignOptions{Warren: warren, Binaries: bins, Version: "1.2.3-rc.1", KeyFile: keyUntrusted, Out: filepath.Join(dir, "out-untrusted"), Stdout: &stdout, Stderr: &stderr})
	if err == nil {
		t.Fatal("signed with a key the release does not trust")
	}
}
