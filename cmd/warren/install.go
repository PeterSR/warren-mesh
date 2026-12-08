package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"

	"github.com/warren-mesh/warren-mesh/internal/artifact"
	"github.com/warren-mesh/warren-mesh/internal/bundle"
	"github.com/warren-mesh/warren-mesh/internal/burrowproof"
	"github.com/warren-mesh/warren-mesh/internal/daemon"
	"github.com/warren-mesh/warren-mesh/internal/invite"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/preset"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
	"github.com/warren-mesh/warren-mesh/sdk/go/version"
	"go.yaml.in/yaml/v3"
)

type installFlags struct {
	Preset, Bundle, SHA256, Artifacts, Node, JoinFile, Join, Grant string
	Trust                                                          []string
	Unmanaged                                                      bool
	// LinkConfigs and LinkShared replace the config and the shared section
	// of named Links of the preset: link name to the JSON object that goes
	// into the Link.
	LinkConfigs, LinkShared map[string]json.RawMessage
	// Proof is set when `warren burrow` runs this installer: once the
	// install is confirmed, the installer prints this node's key proof.
	Proof burrowProofArgs
}

// burrowProofArgs is what a burrow run passes to prove the target's key:
// its nonce, the target as the burrower named it (base64url on the command
// line) and the burrower's key.
type burrowProofArgs struct{ Nonce, Target, Inviter string }

func (p *burrowProofArgs) check() error {
	if p.Nonce == "" && p.Target == "" && p.Inviter == "" {
		return nil
	}
	target, err := burrowproof.DecodeTarget(p.Target)
	if err != nil || !burrowproof.ValidNonce(p.Nonce) || object.CanonicalKey(p.Inviter) != nil {
		return errors.New("--burrow-nonce, --burrow-target and --burrow-inviter go together and must be well formed")
	}
	p.Target = target
	return nil
}

// errOldTarget is the answer of a target warren that predates the proof.
var errOldTarget = errors.New("target warren too old to prove its key; upgrade it or wipe and burrow")

// printBurrowProof asks this node's warren to sign the burrow run's nonce
// and prints the proof line the burrower looks for. It does nothing for an
// install that was not started by burrow.
func printBurrowProof(ctx context.Context, c *client, p burrowProofArgs) error {
	if p.Nonce == "" {
		return nil
	}
	var answer struct{ Key, Signature string }
	err := c.call(ctx, http.MethodPost, "/v1/control/burrow-proof", map[string]string{"nonce": p.Nonce, "target": p.Target, "inviter": p.Inviter}, &answer) // output:ok prints the key and signature of the answer through outf and termOut, which clean it
	var refusal *upgrade.Error
	if errors.As(err, &refusal) && (refusal.Status == http.StatusNotFound || refusal.Status == http.StatusMethodNotAllowed) {
		return errOldTarget
	}
	if err != nil {
		return fmt.Errorf("prove this node's key to the burrowing node: %w", err)
	}
	outln(burrowproof.Line(answer.Key, answer.Signature))
	return nil
}

type installState struct {
	Mode, MeshID, Inviter, Node, Join, Grant, Digest string
	Done                                             bool
	// LinkConfigs and LinkShared are the canonical JSON of the --link-config
	// and --link-shared overrides, kept so a retry can be compared with the
	// original attempt.
	LinkConfigs, LinkShared string
}

// linkFlagsRefusal is why a supervisor selection cannot carry Link values.
const linkFlagsRefusal = "--supervisor cannot be combined with --link-config or --link-shared on an existing install: the Link values are fixed when the mesh is installed"

func install(ctx context.Context, opt daemon.InstallOptions, f installFlags, c *client) error {
	if f.Bundle != "" && f.Preset != "" || f.Join != "" && f.JoinFile != "" || f.Grant != "" && f.Unmanaged {
		return errors.New("select one bundle, join method, and management policy")
	}
	if f.Grant != "" && object.CanonicalKey(f.Grant) != nil {
		return errors.New("--grant expects a full member key")
	}
	if f.Node != "" && object.ValidName(object.KindProgram, f.Node) != nil {
		return errors.New("--node expects a valid node name")
	}
	if _, err := artifact.ParseRef("sha256:" + f.SHA256); f.SHA256 != "" && err != nil {
		return errors.New("--sha256 expects 64 lowercase hex digits")
	}
	// Before the lock, the artifact store or any record: a runtime directory
	// whose sockets would not fit leaves nothing behind.
	if err := daemon.CheckRuntime(filepath.Dir(opt.RuntimeDir), opt.Mesh); err != nil {
		return err
	}
	if err := f.Proof.check(); err != nil {
		return err
	}
	lib, err := filepath.Abs(opt.LibDir)
	if err != nil {
		return err
	}
	opt.LibDir = lib
	unlock, err := localLock(opt.StateDir, "install.lock")
	if err != nil {
		return err
	}
	defer unlock()
	if !opt.Print {
		// An install, fresh or over a half-removed state, voids what an
		// uninstall of an earlier one left behind (a retry record would make
		// a later uninstall of this install count as a retry), and takes the
		// identity the mesh's refs and an uninstall are bound to.
		base := filepath.Dir(opt.StateDir)
		if err := daemon.CleanTombstones(base, opt.Mesh); err != nil {
			return err
		}
		if err := daemon.RemoveUninstallRecord(base, opt.Mesh); err != nil {
			return err
		}
		if _, err := artifact.EnsureInstallID(opt.StateDir); err != nil {
			return err
		}
	}
	hasLinkFlags := len(f.LinkConfigs) > 0 || len(f.LinkShared) > 0
	if f.Preset == "" && f.Bundle == "" && opt.Supervisor != "" && f.Join == "" && f.JoinFile == "" && f.Grant == "" && !f.Unmanaged && f.Node == "" {
		if hasLinkFlags {
			return errors.New(linkFlagsRefusal)
		}
		// Existing installs can resume or switch their supervisor without a
		// release. The installed Warren and its current objects stay in use.
		if _, err := os.Stat(supervisor.SeedPath(opt.StateDir)); err == nil {
			return daemon.InstallSupervisor(ctx, opt)
		}
		if _, err := os.Stat(filepath.Join(opt.StateDir, "supervisor-switch.json")); err == nil {
			if _, err := os.Stat(filepath.Join(opt.StateDir, "install.json")); errors.Is(err, os.ErrNotExist) {
				return daemon.InstallSupervisor(ctx, opt)
			}
		}
		if opt.Print {
			return daemon.InstallSupervisor(ctx, opt)
		}
	}
	linkConfigs, err := canonicalLinkConfigs(f.LinkConfigs)
	if err != nil {
		return err
	}
	linkShared, err := canonicalLinkConfigs(f.LinkShared)
	if err != nil {
		return err
	}
	var wanted = installState{Mode: "init", Node: f.Node, Grant: f.Grant, LinkConfigs: linkConfigs, LinkShared: linkShared}
	joinBody := map[string]any{"node": f.Node}
	switch {
	case f.JoinFile != "":
		raw, err := readSmallFile(f.JoinFile, 4096)
		if err != nil {
			return fmt.Errorf("read join file: %w", err)
		}
		code, err := invite.Parse(string(raw))
		if err != nil {
			return errors.New("join file does not contain a valid invite")
		}
		if f.Node != "" && code.Node != "" && f.Node != code.Node {
			return errors.New("--node differs from the invite")
		}
		if wanted.Node == "" {
			wanted.Node = code.Node
		}
		if object.CanonicalKey(code.Inviter) != nil || object.ValidName(object.KindLink, code.Component) != nil {
			return errors.New("join file does not contain a valid invite")
		}
		wanted.Inviter = code.Inviter
		wanted.Mode, wanted.MeshID = "invite", code.Mesh
		joinBody["code"], joinBody["keepRoute"] = strings.TrimSpace(string(raw)), true
	case f.Join != "":
		link, address, ok := strings.Cut(f.Join, ":")
		if !ok || address == "" || object.ValidName(object.KindLink, link) != nil ||
			len(address) > 512 || strings.ContainsAny(address, " \t\r\n\x00") {
			return errors.New("--join expects link:address")
		}
		wanted.Mode, wanted.Join = "join", f.Join
		joinBody["link"], joinBody["address"], joinBody["keepRoute"] = link, address, true
	}

	path := filepath.Join(opt.StateDir, "install.json")
	saved, exists, err := loadRecord[installState](path)
	if err != nil {
		return err
	}
	if exists && opt.Supervisor != "" && hasLinkFlags {
		return errors.New(linkFlagsRefusal)
	}
	if !exists {
		if _, err := os.Lstat(filepath.Join(opt.StateDir, "node.key")); err == nil {
			return errors.New("this mesh already has a node; use --supervisor to switch its supervisor, or --mesh <name> to install another mesh on this host")
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if _, err := os.Lstat(supervisor.SeedPath(opt.StateDir)); err == nil {
			return errors.New("this mesh already has a supervisor; use --supervisor to switch it, or --mesh <name> to install another mesh on this host")
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	keys, err := installTrust(opt.StateDir, f.Trust)
	if err != nil {
		return err
	}
	trust, err := bundle.NewTrust(true, keys...)
	if err != nil {
		return err
	}
	platform := runtime.GOOS + "/" + runtime.GOARCH
	var m *bundle.Manifest
	var embedded string
	if f.Bundle != "" {
		sig, err := readSmallFile(f.Bundle+".minisig", 16<<10)
		if err != nil {
			return fmt.Errorf("bundle needs a detached archive signature: %w", err)
		}
		got, err := bundle.VerifyArchive(f.Bundle, sig, trust)
		if err != nil {
			return err
		}
		if f.SHA256 != "" && got != f.SHA256 {
			return errors.New("bundle does not match --sha256")
		}
		wanted.Digest = got
		b, err := bundle.Extract(f.Bundle, filepath.Join(opt.StateDir, "bundles"), bundle.Options{
			SHA256: got, Want: bundle.Want{Platform: platform}, Trust: trust})
		if err != nil {
			return err
		}
		m, embedded = b.Manifest, b.Dir
	} else {
		p, err := preset.Load(ctx, f.Preset, platform, f.SHA256, trust)
		if err != nil {
			return err
		}
		m = p.Manifest
		wanted.Digest, _ = fsutil.SHA256Reader(bytes.NewReader(p.Document))
	}
	if err := bundle.CheckCoreVersion(m.Header.Version, version.Version); err != nil {
		return err
	}
	if exists {
		want := wanted
		want.Done = saved.Done
		// For a join without an invite, the initial mesh id was learned from
		// the admitted sponsor and recorded at completion.
		if want.Mode != "invite" {
			want.MeshID = saved.MeshID
		}
		if err := linkDifference("--link-config", saved.LinkConfigs, want.LinkConfigs); err != nil {
			return err
		}
		if err := linkDifference("--link-shared", saved.LinkShared, want.LinkShared); err != nil {
			return err
		}
		if saved != want {
			return errors.New("this mesh has a different install attempt; use the original preset and join options")
		}
		if saved.Done && !opt.Print {
			// A previous install may have succeeded but the supervisor may now
			// be stopped. Reuse its signed seed to make the same mesh available.
			if err := confirmInstalled(ctx, c, saved); err == nil {
				return printBurrowProof(ctx, c, f.Proof)
			}
			seed, err := supervisor.ReadSeed(supervisor.SeedPath(opt.StateDir))
			if err != nil {
				return err
			}
			opt.Supervisor = seed.Supervisor.Path
			if err := daemon.InstallSupervisor(ctx, opt); err != nil {
				return err
			}
			if err := confirmInstalled(ctx, c, saved); err != nil {
				return err
			}
			return printBurrowProof(ctx, c, f.Proof)
		}
	}
	if m.Header.Core == "" || m.Header.Supervisor == "" {
		return errors.New("install source must declare core and supervisor artifacts")
	}
	store := &artifact.Store{Dir: lib, Mesh: opt.Mesh, State: opt.StateDir}
	paths, err := preset.Resolve(ctx, m.Header, platform, f.Artifacts, embedded, store, artifact.Policy{})
	if err != nil {
		return err
	}
	opt.Warren = paths[m.Header.Core]
	switch {
	case opt.Supervisor == "":
		opt.Supervisor = paths[m.Header.Supervisor]
	case paths[opt.Supervisor] != "":
		opt.Supervisor = paths[opt.Supervisor]
	}
	if opt.Print {
		return daemon.InstallSupervisor(ctx, opt)
	}

	manifests, err := installObjects(m, platform, embedded, wanted.Grant, f.LinkConfigs, f.LinkShared)
	if err != nil {
		return err
	}
	if !exists {
		if err := saveRecord(path, wanted); err != nil {
			return err
		}
	}
	if err := daemon.InstallSupervisor(ctx, opt); err != nil {
		return err
	}
	var status daemon.Status
	if err := c.call(ctx, http.MethodGet, "/v1/control/status", nil, &status); err != nil { // output:ok reads the answer for its own logic and prints none of it
		return err
	}
	if status.Mesh == "" {
		var staged struct {
			Changes []daemon.Change
			Stopped string
		}
		if err := c.call(ctx, http.MethodPost, "/v1/control/apply", map[string]any{"objects": manifests}, &staged); err != nil { // output:ok reads the answer for its own logic and prints none of it
			return fmt.Errorf("stage install defaults: %w", err)
		}
		if staged.Stopped != "" {
			return fmt.Errorf("stage install defaults: %s", staged.Stopped)
		}
		if len(staged.Changes) != len(manifests) {
			return errors.New("install defaults did not all stage")
		}
		route := "/v1/control/join"
		if wanted.Mode == "init" {
			route = "/v1/control/init"
		}
		if err := c.call(ctx, http.MethodPost, route, joinBody, nil); err != nil { // output:ok reads the answer for its own logic and prints none of it
			if wanted.Mode == "invite" {
				return errors.New("invite join failed; check the sponsor and installed links, then retry")
			}
			return err
		}
	}
	if err := c.call(ctx, http.MethodGet, "/v1/control/status", nil, &status); err != nil { // output:ok prints the node name and key of the answer through outf, which cleans it
		return err
	}
	if err := checkInstalledStatus(status, wanted); err != nil {
		return err
	}
	wanted.MeshID, wanted.Done = status.Mesh, true
	if err := saveRecord(path, wanted); err != nil {
		return err
	}
	outf("installed %s (%s)\n", status.Node, status.Key)
	placeCommand(termOut(), commandDir())
	return printBurrowProof(ctx, c, f.Proof)
}

func checkInstalledStatus(status daemon.Status, wanted installState) error {
	if status.State != "active" || status.Mesh == "" || status.Staged != 0 ||
		(wanted.Node != "" && status.Node != wanted.Node) || (wanted.MeshID != "" && status.Mesh != wanted.MeshID) {
		return errors.New("installed node has not finished starting in the expected mesh")
	}
	return nil
}

func confirmInstalled(ctx context.Context, c *client, saved installState) error {
	var status daemon.Status
	if err := c.call(ctx, http.MethodGet, "/v1/control/status", nil, &status); err != nil { // output:ok prints the node name and key of the answer through outf, which cleans it
		return err
	}
	if err := checkInstalledStatus(status, saved); err != nil {
		return err
	}
	outf("installed %s (%s)\n", status.Node, status.Key)
	return nil
}

func installObjects(m *bundle.Manifest, platform, embedded, grant string, linkConfigs, linkShared map[string]json.RawMessage) ([]daemon.Manifest, error) {
	var out []daemon.Manifest
	policy := daemon.Manifest{Kind: object.KindNodePolicy, Metadata: daemon.ManifestMetadata{Name: object.FixedName}}
	policySpec := map[string]json.RawMessage{}
	haveLink := map[string]bool{}
	digests := map[string]bool{}
	for _, a := range m.Header.Artifacts {
		if a.Platform == platform {
			digests[a.Ref()] = true
		}
	}
	for _, o := range m.Objects {
		if o.Kind == object.KindLink {
			haveLink[o.Metadata.Name] = true
		}
		if o.Kind == object.KindNodePolicy {
			if err := json.Unmarshal(o.Spec, &policySpec); err != nil {
				return nil, err
			}
			continue
		}
		if o.Kind == object.KindProgram {
			var spec map[string]json.RawMessage
			if err := json.Unmarshal(o.Spec, &spec); err != nil {
				return nil, err
			}
			if ref := spec["artifact"]; len(ref) > 0 {
				var digest string
				if err := json.Unmarshal(ref, &digest); err != nil {
					return nil, err
				}
				if digest != "" && !digests[digest] {
					return nil, fmt.Errorf("the Program/%s uses an artifact that is not listed for %s", o.Metadata.Name, platform)
				}
			}
			for _, key := range []string{"path", "workdir"} {
				var p string
				if raw := spec[key]; len(raw) != 0 {
					if err := json.Unmarshal(raw, &p); err != nil {
						return nil, err
					}
				}
				if p == "" || m.Header.Classify(p) != bundle.PathRelative {
					continue
				}
				if embedded == "" {
					return nil, errors.New("preset program path must name an artifact")
				}
				spec[key], _ = json.Marshal(filepath.Join(embedded, filepath.FromSlash(p)))
			}
			o.Spec, _ = json.Marshal(spec)
		}
		if o.Kind == object.KindLink {
			cfg, hasConfig := linkConfigs[o.Metadata.Name]
			shared, hasShared := linkShared[o.Metadata.Name]
			if hasConfig || hasShared {
				var spec map[string]json.RawMessage
				if err := json.Unmarshal(o.Spec, &spec); err != nil {
					return nil, err
				}
				if hasConfig {
					spec["config"] = cfg
				}
				if hasShared {
					spec["shared"] = shared
				}
				o.Spec, _ = json.Marshal(spec)
			}
		}
		out = append(out, daemon.Manifest{APIVersion: o.APIVersion, Kind: o.Kind, Spec: o.Spec,
			Metadata: daemon.ManifestMetadata{Name: o.Metadata.Name, Labels: o.Metadata.Labels, Annotations: o.Metadata.Annotations}})
	}
	for flag, section := range map[string]map[string]json.RawMessage{"--link-config": linkConfigs, "--link-shared": linkShared} {
		for name := range section {
			if !haveLink[name] {
				return nil, fmt.Errorf("%s: the preset has no Link %q", flag, name)
			}
		}
	}
	rules := []any{}
	if grant != "" {
		rules = append(rules, map[string]any{"name": "admin", "kinds": []string{"*"}, "from": map[string][]string{"keys": {grant}}})
	}
	policySpec["accept"], _ = json.Marshal(rules)
	policy.Spec, _ = json.Marshal(policySpec)
	if len(out) >= 256 {
		return nil, errors.New("install defaults exceed the local apply limit after adding the NodePolicy")
	}
	return append(out, policy), nil
}

// parseLinkSections reads `<flag> <link>=<file>` values: each file is a JSON
// or YAML object that replaces that section of the named Link.
func parseLinkSections(flag string, values []string) (map[string]json.RawMessage, error) {
	out := map[string]json.RawMessage{}
	for _, v := range values {
		name, file, ok := strings.Cut(v, "=")
		if !ok || file == "" || object.ValidName(object.KindLink, name) != nil {
			return nil, fmt.Errorf("%s expects <link name>=<file>", flag)
		}
		if _, dup := out[name]; dup {
			return nil, fmt.Errorf("%s names Link %q twice", flag, name)
		}
		raw, err := readSmallFile(file, object.MaxLinkSection)
		if err != nil {
			return nil, fmt.Errorf("read %s file: %w", flag, err)
		}
		// JSON first, kept as the file's own bytes (compacted) so numbers
		// and strings keep exactly the value they have in the file and
		// nothing is HTML-escaped; YAML is the fallback.
		var probe map[string]json.RawMessage
		if json.Unmarshal(raw, &probe) == nil && probe != nil {
			var buf bytes.Buffer
			if err := json.Compact(&buf, raw); err != nil {
				return nil, fmt.Errorf("%s file %s: %w", flag, file, err)
			}
			out[name] = buf.Bytes()
			continue
		}
		var doc map[string]any
		if yaml.Unmarshal(raw, &doc) != nil || doc == nil {
			return nil, fmt.Errorf("%s file %s is not a YAML or JSON object", flag, file)
		}
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(doc); err != nil {
			return nil, fmt.Errorf("%s file %s: %w", flag, file, err)
		}
		out[name] = bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
	}
	return out, nil
}

// linkDifference names the Link whose section differs between the original
// install attempt and this one (both canonical JSON as kept in install.json).
func linkDifference(flag, saved, wanted string) error {
	if saved == wanted {
		return nil
	}
	var a, b map[string]json.RawMessage
	_ = json.Unmarshal([]byte(saved), &a)
	_ = json.Unmarshal([]byte(wanted), &b)
	var names []string
	for n := range a {
		if !bytes.Equal(a[n], b[n]) {
			names = append(names, n)
		}
	}
	for n := range b {
		if _, ok := a[n]; !ok {
			names = append(names, n)
		}
	}
	slices.Sort(names)
	names = slices.Compact(names)
	section := strings.TrimPrefix(flag, "--link-")
	return fmt.Errorf("this mesh has a different install attempt: the %s of Link %s (%s) is not the one it was installed with; use the original options",
		section, strings.Join(names, ", "), flag)
}

// canonicalLinkConfigs is the form of the overrides kept in install.json:
// JSON with sorted keys (encoding/json sorts map keys), empty for none.
func canonicalLinkConfigs(c map[string]json.RawMessage) (string, error) {
	if len(c) == 0 {
		return "", nil
	}
	raw, err := json.Marshal(c)
	return string(raw), err
}

func installTrust(dir string, flags []string) ([]string, error) {
	raw, err := readSmallFile(filepath.Join(dir, "trust.keys"), 16<<10)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	keys := append([]string(nil), flags...)
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line != "" && !strings.HasPrefix(line, "#") && !strings.HasPrefix(line, "untrusted comment:") {
			keys = append(keys, line)
		}
	}
	return keys, nil
}

func readSmallFile(path string, limit int64) ([]byte, error) {
	if path != "-" {
		raw, err := fsutil.ReadSmallFollow(path, limit)
		if errors.Is(err, fsutil.ErrTooLarge) {
			return nil, errors.New("file exceeds size limit")
		}
		return raw, err
	}
	raw, err := io.ReadAll(io.LimitReader(os.Stdin, limit+1))
	if int64(len(raw)) > limit {
		return nil, errors.New("file exceeds size limit")
	}
	return raw, err
}

func localLock(dir, name string) (func(), error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	if err := fsutil.CheckPrivateDir(dir); err != nil {
		return nil, err
	}
	return fsutil.TryLockPath(filepath.Join(dir, name))
}

func loadRecord[T any](path string) (T, bool, error) {
	var v T
	raw, err := readSmallFile(path, 64<<10)
	if errors.Is(err, os.ErrNotExist) {
		return v, false, nil
	}
	if err != nil {
		return v, false, err
	}
	err = json.Unmarshal(raw, &v)
	return v, true, err
}

func saveRecord(path string, v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return fsutil.WriteAtomic(path, raw, 0600)
}
