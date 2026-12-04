package main

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestPublicKeyLine(t *testing.T) {
	out := "public key: RWabc\ntrust key:  ed25519:xyz\n"
	if got, ok := publicKeyLine(out); !ok || got != "RWabc" {
		t.Fatalf("got %q, %v", got, ok)
	}
	if _, ok := publicKeyLine("trust key:  ed25519:xyz\n"); ok {
		t.Fatal("found a key that is not there")
	}
}

func TestReleaseBinaries(t *testing.T) {
	in := `[
	 {"name":"warren-linux-amd64","path":"dist/a/warren","type":"Binary"},
	 {"name":"warren-windows-arm64.exe","path":"dist/b/warren.exe","type":"Binary"},
	 {"name":"warren-linux-386","path":"dist/c","type":"Binary"},
	 {"name":"warren-linux-amd64.tar.gz","path":"dist/d","type":"Archive"},
	 {"name":"warren-darwin-arm64","path":"dist/e","type":"Archive"},
	 {"name":"checksums.txt","path":"dist/checksums.txt","type":"Checksum"}
	]`
	got, err := releaseBinaries([]byte(in))
	if err != nil {
		t.Fatal(err)
	}
	want := []asset{{"dist/a/warren", "warren-linux-amd64"}, {"dist/b/warren.exe", "warren-windows-arm64.exe"}}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	if _, err := releaseBinaries([]byte("{")); err == nil {
		t.Fatal("accepted bad JSON")
	}
}

func sum(s string) string {
	h := sha256.Sum256([]byte(s))
	return hex.EncodeToString(h[:])
}

func TestVerifyChecksums(t *testing.T) {
	dir := t.TempDir()
	for name, content := range map[string]string{"a": "one", "b": "two"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	good := sum("one") + "  a\n" + sum("two") + "  b\n"
	tests := []struct {
		name, text string
		ok         bool
	}{
		{"matching", good, true},
		{"mismatch", sum("one") + "  a\n" + sum("other") + "  b\n", false},
		{"missing file", good + sum("x") + "  c\n", false},
		{"short sum", "abc  a\n", false},
		{"not hex", strings.Repeat("z", 64) + "  a\n", false},
		{"one space", sum("one") + " a\n", false},
		{"empty", "", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := verifyChecksums(dir, []byte(tt.text)); (err == nil) != tt.ok {
				t.Fatalf("err = %v, want ok = %v", err, tt.ok)
			}
		})
	}
}

func TestChecksumFileAndList(t *testing.T) {
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "b"), []byte("two"), 0o644)
	os.WriteFile(filepath.Join(dir, "a"), []byte("one"), 0o644)
	os.Mkdir(filepath.Join(dir, "sub"), 0o755)
	names, err := listFiles(dir)
	if err != nil || !slices.Equal(names, []string{"a", "b"}) {
		t.Fatalf("got %v, %v", names, err)
	}
	b, err := checksumFile(dir, names)
	if err != nil || string(b) != sum("one")+"  a\n"+sum("two")+"  b\n" {
		t.Fatalf("got %q, %v", b, err)
	}
	if err := verifyChecksums(dir, b); err != nil {
		t.Fatal(err)
	}
}
