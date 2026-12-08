// Package modules is the registry of the repository's Go modules and
// binaries. Every tool that has to know which modules exist, which binaries
// they build and where the templates live reads it from here: the module
// tool (scripts/modules), release signing, notices, the cross build, the
// layer lint and the tests that build binaries. It imports only the standard
// library so scripts and tests can use it.
package modules

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// Root is the module path of the repository's root module.
const Root = "github.com/warren-mesh/warren-mesh"

// SDK is the directory of the SDK module.
const SDK = "sdk/go"

// ReleaseGo is the Go release every release binary is built with. The release
// workflow and every fixed go-version of the CI workflows carry the same
// literal, which gen -check compares with this constant. Raise them together.
const ReleaseGo = "1.26.11"

// ToolchainRelease is the value of Binary.GoToolchain that ties a binary to
// ReleaseGo.
const ToolchainRelease = "release"

// Kind says what a module is for. The words are chosen so that no package
// move touches them.
type Kind string

const (
	KindCore   Kind = "core"
	KindAPI    Kind = "api"
	KindPlugin Kind = "plugin"
)

// Module is one Go module of the repository.
type Module struct {
	Dir  string // slash path from the repository root; "." for the root
	Kind Kind
}

// Path is the module path.
func (m Module) Path() string {
	if m.Dir == "." {
		return Root
	}
	return Root + "/" + m.Dir
}

// Binary is a program the repository builds.
type Binary struct {
	Name      string   // "warren-link-tcp"
	Module    string   // Module.Dir
	Main      string   // module-relative: "." or "./cmd/warren"
	Platforms []string // "linux/amd64", ...
	Released  bool     // built by goreleaser, signed into presets and bundles
	Ldflags   string   // extra -X flags beyond channel and prerelease
	Template  string   // module-relative path of <name>.warren.yaml, "" if none
	// GoToolchain is "" for a binary that builds on any supported Go, or
	// ToolchainRelease for one that is built and tested on ReleaseGo only (it
	// links runtime internals, so another Go may not link or run it). The
	// module tool skips a module whose binaries all say so when the Go in use
	// is not ReleaseGo, and the wireguard CI job tests it.
	GoToolchain string
	// RootTestStub is set for a binary whose real build the root module's
	// tests must not compile (it is large, or needs ReleaseGo): testbin.Build
	// builds a stub for it and testbin.BuildReal the real binary.
	RootTestStub bool
}

// Platforms is every platform Warren builds for.
var Platforms = []string{"linux/amd64", "linux/arm64", "darwin/amd64", "darwin/arm64", "windows/amd64", "windows/arm64"}

var linuxOnly = []string{"linux/amd64", "linux/arm64"}

// Registry is a set of modules and binaries. Repo is this repository's; tests
// of the functions below build their own with invented directories.
type Registry struct {
	Modules  []Module // root first, then the SDK, then plugins sorted
	Binaries []Binary // goreleaser order: warren, exec, systemd, link-tcp, link-ssh, tailscale, update; bench last
}

// Repo is this repository's registry.
var Repo = Registry{
	Modules: []Module{
		{Dir: ".", Kind: KindCore},
		{Dir: "sdk/go", Kind: KindAPI},
		{Dir: "plugins/warren-bench", Kind: KindPlugin},
		{Dir: "plugins/warren-exec", Kind: KindPlugin},
		{Dir: "plugins/warren-link-ssh", Kind: KindPlugin},
		{Dir: "plugins/warren-link-tcp", Kind: KindPlugin},
		{Dir: "plugins/warren-link-wireguard-netstack", Kind: KindPlugin},
		{Dir: "plugins/warren-systemd", Kind: KindPlugin},
		{Dir: "plugins/warren-tailscale", Kind: KindPlugin},
		{Dir: "plugins/warren-update", Kind: KindPlugin},
	},
	Binaries: []Binary{
		{Name: "warren", Module: ".", Main: "./cmd/warren", Platforms: Platforms, Released: true,
			Ldflags: "-X " + Root + "/internal/bundle.trustedReleaseKeys={{ .Env.WARREN_RELEASE_KEYS }}"},
		{Name: "warren-exec", Module: "plugins/warren-exec", Main: ".", Platforms: Platforms, Released: true},
		{Name: "warren-systemd", Module: "plugins/warren-systemd", Main: ".", Platforms: linuxOnly, Released: true},
		{Name: "warren-link-tcp", Module: "plugins/warren-link-tcp", Main: ".", Platforms: Platforms, Released: true, Template: "warren-link-tcp.warren.yaml"},
		{Name: "warren-link-ssh", Module: "plugins/warren-link-ssh", Main: ".", Platforms: Platforms, Released: true, Template: "warren-link-ssh.warren.yaml"},
		{Name: "warren-tailscale", Module: "plugins/warren-tailscale", Main: ".", Platforms: Platforms, Released: true, Template: "warren-tailscale.warren.yaml"},
		{Name: "warren-update", Module: "plugins/warren-update", Main: ".", Platforms: Platforms, Released: true, Template: "warren-update.warren.yaml"},
		{Name: "warren-bench", Module: "plugins/warren-bench", Main: ".", Platforms: Platforms, Template: "warren-bench.warren.yaml"},
		{Name: "warren-link-wireguard-netstack", Module: "plugins/warren-link-wireguard-netstack", Main: ".", Platforms: Platforms, Released: true,
			Template: "warren-link-wireguard-netstack.warren.yaml", GoToolchain: ToolchainRelease, RootTestStub: true},
	},
}

// ReleaseOnly reports whether the module has binaries and all of them are
// built on ReleaseGo only.
func (r Registry) ReleaseOnly(dir string) bool {
	n := 0
	for _, b := range r.Binaries {
		if b.Module != dir {
			continue
		}
		if b.GoToolchain != ToolchainRelease {
			return false
		}
		n++
	}
	return n > 0
}

// RequireReleaseGoEnv names the environment variable that turns a skip off
// ReleaseGo into an error: the CI job that is the only full coverage of a
// release-toolchain module sets it, so a Go that is not ReleaseGo cannot make
// the job a green no-op.
const RequireReleaseGoEnv = "WARREN_REQUIRE_RELEASE_GO"

// RequireReleaseGo reports whether RequireReleaseGoEnv is set to 1.
func RequireReleaseGo() bool { return os.Getenv(RequireReleaseGoEnv) == "1" }

// SkipOnGo reports whether a module is skipped by tools running on the Go
// version goVersion (the output of go env GOVERSION, such as "go1.26.8"):
// those of a module that is ReleaseOnly when it is not ReleaseGo.
func (r Registry) SkipOnGo(dir, goVersion string) bool {
	return r.ReleaseOnly(dir) && goVersion != "go"+ReleaseGo
}

// SkipDecision is SkipOnGo with the requirement applied: where require is set
// (RequireReleaseGo), a module that would be skipped is an error instead.
func (r Registry) SkipDecision(dir, goVersion string, require bool) (skip bool, err error) {
	if !r.SkipOnGo(dir, goVersion) {
		return false, nil
	}
	if require {
		return false, fmt.Errorf("%s is built and tested on go%s only, this is %s, and %s is set", dir, ReleaseGo, goVersion, RequireReleaseGoEnv)
	}
	return true, nil
}

// Tools are the linters the module tool runs, pinned in one place.
var Tools = map[string]string{
	"staticcheck":   "honnef.co/go/tools/cmd/staticcheck@v0.8.2",
	"govulncheck":   "golang.org/x/vuln/cmd/govulncheck@v1.9.0",
	"golangci-lint": "github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.13.2",
}

// RepoRoot walks up from the working directory to the directory that holds
// internal/modules.
func RepoRoot() (string, error) {
	d, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		if fi, err := os.Stat(filepath.Join(d, "internal", "modules")); err == nil && fi.IsDir() {
			return d, nil
		}
		p := filepath.Dir(d)
		if p == d {
			return "", errors.New("modules: no repository root above the working directory")
		}
		d = p
	}
}

// Owner returns the module that owns a repository-relative path (slash or
// backslash separators) and the path relative to that module.
func (r Registry) Owner(rel string) (Module, string, bool) {
	p := strings.ReplaceAll(rel, `\`, "/")
	p = strings.TrimPrefix(p, "./")
	best := -1
	for i, m := range r.Modules {
		switch {
		case m.Dir == ".":
			if best < 0 {
				best = i
			}
		case p == m.Dir || strings.HasPrefix(p, m.Dir+"/"):
			if best < 0 || r.Modules[best].Dir == "." || len(m.Dir) > len(r.Modules[best].Dir) {
				best = i
			}
		}
	}
	if best < 0 {
		return Module{}, "", false
	}
	m := r.Modules[best]
	if m.Dir == "." {
		return m, p, true
	}
	return m, strings.TrimPrefix(strings.TrimPrefix(p, m.Dir), "/"), true
}

// Owner is Repo.Owner.
func Owner(rel string) (Module, string, bool) { return Repo.Owner(rel) }

// Released returns the binaries goreleaser builds, in release order.
func (r Registry) Released() []Binary {
	var out []Binary
	for _, b := range r.Binaries {
		if b.Released {
			out = append(out, b)
		}
	}
	return out
}

// Released is Repo.Released.
func Released() []Binary { return Repo.Released() }

// Find returns the binary with the given name.
func (r Registry) Find(name string) (Binary, bool) {
	for _, b := range r.Binaries {
		if b.Name == name {
			return b, true
		}
	}
	return Binary{}, false
}

// Module returns the module with the given directory.
func (r Registry) Module(dir string) (Module, bool) {
	for _, m := range r.Modules {
		if m.Dir == dir {
			return m, true
		}
	}
	return Module{}, false
}

// API returns the SDK module: the module of kind api.
func (r Registry) API() (Module, bool) {
	for _, m := range r.Modules {
		if m.Kind == KindAPI {
			return m, true
		}
	}
	return Module{}, false
}

// ByKind returns the modules of one kind; an empty kind returns them all.
func (r Registry) ByKind(k Kind) []Module {
	var out []Module
	for _, m := range r.Modules {
		if k == "" || m.Kind == k {
			out = append(out, m)
		}
	}
	return out
}

// InRepo reports whether a module path belongs to this repository.
func InRepo(modulePath string) bool {
	return modulePath == Root || strings.HasPrefix(modulePath, Root+"/")
}
