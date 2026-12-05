package preset

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/bundle"
	"github.com/warren-mesh/warren-mesh/sdk/version"
)

func TestReleasePresets(t *testing.T) {
	dir := t.TempDir()
	pub, private, err := bundle.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	trust, err := bundle.NewTrust(true, pub)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("WARREN_PRESET_DIR", dir)
	for _, system := range []string{"linux", "darwin", "windows"} {
		for _, name := range []string{"warren", "warren-systemd", "warren-exec", "warren-link-tcp", "warren-link-ssh", "warren-tailscale", "warren-update"} {
			file := Binary(name, system+"/amd64")
			if err := os.WriteFile(filepath.Join(dir, file), []byte(file), 0700); err != nil {
				t.Fatal(err)
			}
		}
	}
	for name, v := range variants {
		for _, s := range v.systems {
			for _, arch := range []string{"amd64", "arm64"} {
				target := s + "/" + arch
				t.Run(name+"/"+target, func(t *testing.T) {
					doc, err := Build(name, target, version.Release, dir)
					if err != nil {
						t.Fatal(err)
					}
					sig, err := bundle.Sign(private, doc, "throwaway preset fixture")
					if err != nil {
						t.Fatal(err)
					}
					file := filepath.Join(dir, Filename(name, target))
					for p, b := range map[string][]byte{file: doc, file + ".minisig": sig} {
						if err := os.WriteFile(p, b, 0600); err != nil {
							t.Fatal(err)
						}
					}
					p, err := Load(context.Background(), name, target, fileHash(doc), trust)
					if err != nil {
						t.Fatal(err)
					}
					if p.Manifest.Header.Core != "warren" || p.Manifest.Header.Supervisor != v.supervisor ||
						(len(p.Manifest.Objects) > 0) != v.plugins {
						t.Fatalf("unexpected preset: %+v", p.Manifest.Header)
					}
					untrusted, _ := bundle.NewTrust(true)
					if _, err := Load(context.Background(), name, target, "", untrusted); err == nil {
						t.Fatal("accepted a signature without its trust key")
					}
				})
			}
		}
	}
}

func TestBuildRefusesScriptBinary(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"warren", "warren-systemd"} {
		if err := os.WriteFile(filepath.Join(dir, Binary(name, "linux/amd64")), []byte("\x7fELF"), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	script := filepath.Join(dir, Binary("warren-systemd", "linux/amd64"))
	if err := os.WriteFile(script, []byte("#!/bin/sh\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	_, err := Build("linux-systemd", "linux/amd64", version.Release, dir)
	if err == nil || !strings.Contains(err.Error(), "is a script (#!)") {
		t.Fatalf("script binary: %v", err)
	}
}

// A development build looks a named preset up in the release it works
// towards; when that is missing the error says why and what to do.
func TestDevBuildMissingPresetExplains(t *testing.T) {
	t.Setenv("WARREN_PRESET_DIR", t.TempDir())
	_, err := Load(context.Background(), "linux-exec", "linux/amd64", "", nil)
	if err == nil || !strings.Contains(err.Error(), "development build") || !strings.Contains(err.Error(), "WARREN_PRESET_DIR") {
		t.Fatalf("error: %v", err)
	}
}
