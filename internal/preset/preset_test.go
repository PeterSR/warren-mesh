package preset

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/bundle"
	"github.com/warren-mesh/warren-mesh/internal/modules"
	"github.com/warren-mesh/warren-mesh/sdk/go/version"
	"go.yaml.in/yaml/v3"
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
		for _, name := range []string{"warren", "warren-systemd", "warren-exec", "warren-link-tcp", "warren-link-ssh", "warren-link-wireguard-netstack", "warren-tailscale", "warren-update"} {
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

// The binaries the presets name are exactly the released binaries of the
// module registry, and each preset names only binaries built for its platform.
func TestPresetsNameTheReleasedBinaries(t *testing.T) {
	released := map[string]modules.Binary{}
	for _, b := range modules.Released() {
		released[b.Name] = b
	}
	used := map[string]bool{}
	for name, v := range variants {
		for _, system := range v.systems {
			for _, arch := range []string{"amd64", "arm64"} {
				platform := system + "/" + arch
				dir := t.TempDir()
				for n := range released {
					if err := os.WriteFile(filepath.Join(dir, Binary(n, platform)), []byte("binary "+n), 0o700); err != nil {
						t.Fatal(err)
					}
				}
				raw, err := Build(name, platform, "1.2.3", dir)
				if err != nil {
					t.Fatalf("%s %s: %v", name, platform, err)
				}
				var header struct {
					Artifacts []struct {
						Name string `yaml:"name"`
					} `yaml:"artifacts"`
				}
				if err := yaml.NewDecoder(bytes.NewReader(raw)).Decode(&header); err != nil {
					t.Fatal(err)
				}
				if len(header.Artifacts) == 0 {
					t.Fatalf("%s %s names no artifacts", name, platform)
				}
				for _, a := range header.Artifacts {
					b, ok := released[a.Name]
					if !ok {
						t.Errorf("%s %s names %q, which is not a released binary", name, platform, a.Name)
						continue
					}
					used[a.Name] = true
					if !slices.Contains(b.Platforms, platform) {
						t.Errorf("%s names %q for %s, which the registry does not build it for", name, a.Name, platform)
					}
				}
			}
		}
	}
	for n := range released {
		if !used[n] {
			t.Errorf("released binary %q is in no preset", n)
		}
	}
}

// A directory holding exactly the released binaries of the registry for a
// platform (what scripts/devbins builds) is enough for every variant of the
// preset for that platform: no variant needs a binary that is not released, and
// no released binary is missing from what a variant names.
func TestReleasedBinariesCoverEveryVariant(t *testing.T) {
	for _, platform := range modules.Platforms {
		dir := t.TempDir()
		for _, b := range modules.Repo.Released() {
			if len(b.Platforms) > 0 && !slices.Contains(b.Platforms, platform) {
				continue
			}
			if err := os.WriteFile(filepath.Join(dir, Binary(b.Name, platform)), []byte("binary of "+b.Name), 0o755); err != nil {
				t.Fatal(err)
			}
		}
		for name, v := range variants {
			if !slices.Contains(v.systems, osName(platform)) {
				continue
			}
			if _, err := Build(name, platform, "0.0.0-test", dir); err != nil {
				t.Errorf("preset %s for %s from the released binaries: %v", name, platform, err)
			}
		}
	}
}
