package main

import (
	"os"
	"path/filepath"
	"testing"
)

// A .pub that appears after keygen looked refuses the call before a private
// key exists, so a private key is never left without its trust key.
func TestWriteKeypairNeverLeavesAPrivateKeyAlone(t *testing.T) {
	out := filepath.Join(t.TempDir(), "k")
	if err := os.WriteFile(out+".pub", []byte("someone's\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := writeKeypair(out, "ed25519:abc", []byte("private")); err == nil {
		t.Fatal("a .pub that appeared was replaced")
	}
	if _, err := os.Lstat(out); !os.IsNotExist(err) {
		t.Fatalf("a private key was written without its trust key: %v", err)
	}
	if b, _ := os.ReadFile(out + ".pub"); string(b) != "someone's\n" {
		t.Fatalf("the other .pub changed: %q", b)
	}
}

// If the private key cannot be written, the trust key this call made is
// taken back out, and the file that was in the way is left alone.
func TestWriteKeypairRemovesItsPubWhenThePrivateKeyFails(t *testing.T) {
	out := filepath.Join(t.TempDir(), "k")
	if err := os.WriteFile(out, []byte("existing"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := writeKeypair(out, "ed25519:abc", []byte("private")); err == nil {
		t.Fatal("an existing private key was replaced")
	}
	if _, err := os.Lstat(out + ".pub"); !os.IsNotExist(err) {
		t.Fatalf("a .pub was left behind: %v", err)
	}
	if b, _ := os.ReadFile(out); string(b) != "existing" {
		t.Fatalf("the existing key changed: %q", b)
	}
}

func TestWriteKeypair(t *testing.T) {
	out := filepath.Join(t.TempDir(), "k")
	if err := writeKeypair(out, "ed25519:abc", []byte("private")); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(out + ".pub"); string(b) != "ed25519:abc\n" {
		t.Fatalf("pub %q", b)
	}
	if b, _ := os.ReadFile(out); string(b) != "private" {
		t.Fatalf("private %q", b)
	}
}
