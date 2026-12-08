package release

import (
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/warren-mesh/warren-mesh/internal/modules"
)

var versionRe = regexp.MustCompile(`^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$`)

// ValidVersion reports whether s is a release version, without a leading v.
func ValidVersion(s string) bool { return versionRe.MatchString(s) }

// binaries are the programs of a platform that presets and bundles name: the
// released binaries of the module registry.
var binaries = func() []string {
	var names []string
	for _, b := range modules.Released() {
		names = append(names, b.Name)
	}
	return names
}()

// SignOptions is what Sign needs.
type SignOptions struct {
	// Warren is a warren binary for this machine, from the release itself: it
	// signs, and its built-in release keys verify the result, so a signing key
	// the release does not trust fails.
	Warren string
	// Binaries is the directory of the release binaries, named
	// <binary>-<os>-<arch>[.exe].
	Binaries string
	// Version is the release version, without a leading v.
	Version string
	// KeyFile is the minisign private key (unencrypted, mode 0600). It is only
	// passed on as a path, never printed and never put in an environment.
	KeyFile string
	// Out is where the presets (<preset>-<os>-<arch>.yaml and .minisig) and
	// bundles (warren-<version>-<os>-<arch>.tar.gz and .minisig) go.
	Out string
	// Stdout receives what the verification commands print; Stderr receives
	// their errors.
	Stdout, Stderr io.Writer
}

// secretEnv are variables that may hold the signing key or the repository
// variables in the workflow; the warren child processes never need them.
var secretEnv = []string{"RELEASE_KEY", "VARS_JSON"}

type signer struct {
	SignOptions
	work   string
	env    []string
	staged map[string]string
}

// Sign builds and signs a release's presets and per-platform release bundles
// from its binaries, then verifies every signature with the release's own
// warren and the keys built into it.
func Sign(o SignOptions) error {
	if !ValidVersion(o.Version) {
		return fmt.Errorf("version %s is not a release version", o.Version)
	}
	if err := os.MkdirAll(o.Out, 0o777); err != nil {
		return err
	}
	work, err := os.MkdirTemp("", "warren-sign-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(work)
	s := &signer{SignOptions: o, work: work, staged: map[string]string{}}
	// `warren bundle` also adds the archive to an artifact store; keep that here.
	s.env = append(childEnv(os.Environ()), "WARREN_LIB_DIR="+filepath.Join(work, "lib"))

	for _, arch := range []string{"amd64", "arm64"} {
		for _, goos := range []string{"linux", "darwin", "windows"} {
			if err := s.preset("minimal", goos, arch); err != nil {
				return err
			}
		}
		for _, p := range [][2]string{{"linux-systemd", "linux"}, {"linux-exec", "linux"}, {"darwin-exec", "darwin"}, {"windows-exec", "windows"}} {
			if err := s.preset(p[0], p[1], arch); err != nil {
				return err
			}
		}
	}

	// A release bundle holds a platform's default preset and the binaries it
	// names, for `warren node install --bundle` without network access. The
	// detached archive signature covers all of it, so the preset's own
	// signature stays out (a bundle that carries warren.yaml.minisig is a bare
	// preset).
	for _, arch := range []string{"amd64", "arm64"} {
		for _, goos := range []string{"linux", "darwin", "windows"} {
			if err := s.bundle(goos, arch); err != nil {
				return err
			}
		}
	}
	return nil
}

// childEnv drops the variables that may hold secrets.
func childEnv(env []string) []string {
	var out []string
next:
	for _, kv := range env {
		name, _, _ := strings.Cut(kv, "=")
		for _, s := range secretEnv {
			if name == s || name == "WARREN_LIB_DIR" {
				continue next
			}
		}
		out = append(out, kv)
	}
	return out
}

func ext(goos string) string {
	if goos == "windows" {
		return ".exe"
	}
	return ""
}

// run runs warren with args. Its stdout goes to out (nil discards it) and its
// stderr to the signer's.
func (s *signer) run(out io.Writer, args ...string) error {
	cmd := exec.Command(s.Warren, args...)
	cmd.Env = s.env
	cmd.Stdout = out
	cmd.Stderr = s.Stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("warren %s: %w", strings.Join(args[:min(len(args), 2)], " "), err)
	}
	return nil
}

// stage makes a directory with the platform's binaries under their plain
// names, which is how presets and bundles name them.
func (s *signer) stage(goos, arch string) (string, error) {
	key := goos + "-" + arch
	if dir, ok := s.staged[key]; ok {
		return dir, nil
	}
	dir := filepath.Join(s.work, "bin-"+key)
	if err := os.MkdirAll(dir, 0o777); err != nil {
		return "", err
	}
	for _, name := range binaries {
		src := filepath.Join(s.Binaries, name+"-"+key+ext(goos))
		if fi, err := os.Stat(src); err != nil || !fi.Mode().IsRegular() {
			continue
		}
		if err := copyFile(src, filepath.Join(dir, name+ext(goos))); err != nil {
			return "", err
		}
	}
	s.staged[key] = dir
	return dir, nil
}

func (s *signer) preset(name, goos, arch string) error {
	artifacts, err := s.stage(goos, arch)
	if err != nil {
		return err
	}
	file := filepath.Join(s.Out, name+"-"+goos+"-"+arch+".yaml")
	platform := goos + "/" + arch
	if err := s.run(nil, "preset", "build", "--name", name, "--platform", platform, "--version", s.Version,
		"--artifacts", artifacts, "--key", s.KeyFile, "--out", file); err != nil {
		return err
	}
	return s.run(s.Stdout, "preset", "verify", "--name", name, "--platform", platform, "--version", s.Version, file)
}

func (s *signer) bundle(goos, arch string) error {
	name := goos + "-exec"
	if goos == "linux" {
		name = "linux-systemd"
	}
	dir := filepath.Join(s.work, "bundle-"+goos+"-"+arch)
	if err := os.MkdirAll(dir, 0o777); err != nil {
		return err
	}
	if err := copyFile(filepath.Join(s.Out, name+"-"+goos+"-"+arch+".yaml"), filepath.Join(dir, "warren.yaml")); err != nil {
		return err
	}
	staged, err := s.stage(goos, arch)
	if err != nil {
		return err
	}
	entries, err := os.ReadDir(staged)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if err := copyFile(filepath.Join(staged, e.Name()), filepath.Join(dir, e.Name())); err != nil {
			return err
		}
	}
	archive := filepath.Join(s.Out, "warren-"+s.Version+"-"+goos+"-"+arch+".tar.gz")
	if err := s.run(nil, "bundle", dir, "--out", archive, "--key", s.KeyFile); err != nil {
		return err
	}
	return s.run(s.Stdout, "bundle", "verify", "--name", name, "--platform", goos+"/"+arch, "--version", s.Version, archive)
}

// copyFile copies a file with its permission bits, like cp.
func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	fi, err := in.Stat()
	if err != nil {
		return err
	}
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, fi.Mode().Perm())
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		return err
	}
	return out.Close()
}
