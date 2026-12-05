package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/artifact"
	"github.com/warren-mesh/warren-mesh/internal/bundle"
)

// Bundling a signed core preset re-reads it against the --trust-key given to
// the command, and against nothing the command was not given.
func TestBundleHonoursTrustKey(t *testing.T) {
	pub, priv, err := bundle.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	key, err := bundle.ParseTrustKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	preset := []byte("kind: Bundle\nformat: 1\nname: bench\nversion: 1.2.0\nplatform: linux/amd64\n" +
		"artifacts: [{name: warren, platform: linux/amd64, sha256: " + strings.Repeat("b", 64) + ", urls: ['https://example.org/warren']}]\ncore: warren\n")
	sig, err := bundle.Sign(priv, preset, "warren preset bench 1.2.0")
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "preset")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string][]byte{"warren.yaml": preset, "warren.yaml.minisig": sig} {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	flags := func(trust ...string) offlineFlags {
		return offlineFlags{out: filepath.Join(t.TempDir(), "preset.tar.gz"), trust: trust, store: &artifact.Store{Dir: lib(t)}}
	}
	refused := flags()
	if _, _, _, err := buildBundle(refused, dir); err == nil || !strings.Contains(err.Error(), "no trusted key") {
		t.Fatalf("a bundle signed by an unknown key was accepted: %v", err)
	}
	// Nothing of a refused bundle is left behind.
	if _, err := os.Lstat(refused.out); !os.IsNotExist(err) {
		t.Fatalf("the refused archive was written: %v", err)
	}
	if ents, _ := os.ReadDir(filepath.Dir(refused.out)); len(ents) != 0 {
		t.Fatalf("files left beside the refused bundle: %v", ents)
	}
	if ents, _ := os.ReadDir(refused.store.Dir); len(ents) != 0 {
		t.Fatalf("a refused bundle was stored: %v", ents)
	}
	_, _, b, err := buildBundle(flags(key.String()), dir)
	if err != nil {
		t.Fatalf("--trust-key was not honoured: %v", err)
	}
	if b.Signer == nil {
		t.Fatal("the re-read did not verify the signature")
	}
}

func lib(t *testing.T) string {
	dir := filepath.Join(t.TempDir(), "lib")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	return dir
}

// A key that cannot sign leaves nothing stored or written.
func TestBundleBadKeyLeavesNothing(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "preset")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "warren.yaml"), []byte("kind: Bundle\nformat: 1\nname: bench\nversion: 1.2.0\nplatform: linux/amd64\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	f := offlineFlags{out: filepath.Join(t.TempDir(), "b.tar.gz"), store: &artifact.Store{Dir: lib(t)}}
	f.key = filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(f.key, []byte("not a key"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := buildBundle(f, dir); err == nil {
		t.Fatal("a bad key signed a bundle")
	}
	if ents, _ := os.ReadDir(filepath.Dir(f.out)); len(ents) != 0 {
		t.Fatalf("files left after a bad key: %v", ents)
	}
	if ents, _ := os.ReadDir(f.store.Dir); len(ents) != 0 {
		t.Fatalf("an archive was stored: %v", ents)
	}
}

// An unsigned rebuild does not leave the signature of the archive it
// replaced next to the new one.
func TestBundleRebuildDropsOldSignature(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "preset")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "warren.yaml"), []byte("kind: Bundle\nformat: 1\nname: bench\nversion: 1.2.0\nplatform: linux/amd64\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	f := offlineFlags{out: filepath.Join(t.TempDir(), "b.tar.gz"), store: &artifact.Store{Dir: lib(t)}}
	if err := os.WriteFile(f.out+".minisig", []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := buildBundle(f, dir); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(f.out + ".minisig"); !os.IsNotExist(err) {
		t.Fatalf("a stale signature stayed beside the new archive: %v", err)
	}
}
