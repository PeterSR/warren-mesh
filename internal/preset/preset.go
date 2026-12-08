// Package preset defines and builds Warren's release presets. Platform
// choices here are data for the installer, outside the daemon.
package preset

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
	"slices"
	"strings"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/artifact"
	"github.com/warren-mesh/warren-mesh/internal/bundle"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/version"
	"go.yaml.in/yaml/v3"
)

const release = "https://github.com/warren-mesh/warren-mesh/releases/download/v"

type variant struct {
	systems    []string
	supervisor string
	plugins    bool
}

var variants = map[string]variant{
	"linux-systemd": {[]string{"linux"}, "warren-systemd", true},
	"linux-exec":    {[]string{"linux"}, "warren-exec", true},
	"darwin-exec":   {[]string{"darwin"}, "warren-exec", true},
	"windows-exec":  {[]string{"windows"}, "warren-exec", true},
	"minimal":       {[]string{"linux", "darwin", "windows"}, "warren-exec", false},
}

var defaults = map[string]string{"linux": "linux-systemd", "darwin": "darwin-exec", "windows": "windows-exec"}

func osName(platform string) string {
	system, _, _ := strings.Cut(platform, "/")
	return system
}

func Default(platform string) string { return defaults[osName(platform)] }

func Binary(name, platform string) string {
	if osName(platform) == "windows" {
		return name + ".exe"
	}
	return name
}

func Filename(name, platform string) string {
	return name + "-" + strings.ReplaceAll(platform, "/", "-") + ".yaml"
}

// Build produces a portable manifest using the digests of the actual
// binaries from one target's build directory. Program paths are hashes.
func Build(name, platform, releaseVersion, artifacts string) ([]byte, error) {
	v, ok := variants[name]
	system, arch, _ := strings.Cut(platform, "/")
	if !ok || (arch != "amd64" && arch != "arm64") || !slices.Contains(v.systems, system) {
		return nil, errors.New("unknown preset or unsupported preset platform")
	}
	h := bundle.Header{Kind: bundle.KindBundle, Format: bundle.Format, Name: name, Version: releaseVersion,
		Platform: platform, Core: "warren", Supervisor: v.supervisor}
	names := []string{h.Core, h.Supervisor}
	if v.plugins {
		names = append(names, "warren-link-tcp", "warren-link-ssh", "warren-link-wireguard-netstack", "warren-tailscale", "warren-update")
	}
	refs := map[string]string{}
	for _, n := range names {
		base := Binary(n, platform)
		if err := fsutil.CheckNotScript(filepath.Join(artifacts, base)); err != nil {
			return nil, err
		}
		hash, err := fsutil.SHA256File(filepath.Join(artifacts, base))
		if err != nil {
			return nil, err
		}
		a := bundle.Artifact{Name: n, Platform: platform, SHA256: hash,
			URLs: []string{release + releaseVersion + "/" + n + "-" + strings.ReplaceAll(platform, "/", "-") + strings.TrimPrefix(base, n)}}
		h.Artifacts = append(h.Artifacts, a)
		refs[n] = a.Ref()
	}
	var docs []any
	docs = append(docs, h)
	if v.plugins {
		docs = append(docs,
			manifest(object.KindProgram, "tcp", map[string]any{"artifact": refs["warren-link-tcp"]}),
			manifest(object.KindLink, "tcp", map[string]any{"program": "tcp"}),
			manifest(object.KindProgram, "ssh", map[string]any{"artifact": refs["warren-link-ssh"]}),
			manifest(object.KindLink, "ssh", map[string]any{"program": "ssh"}),
			manifest(object.KindProgram, "wireguard-netstack", map[string]any{"artifact": refs["warren-link-wireguard-netstack"]}),
			manifest(object.KindLink, "wireguard-netstack", map[string]any{"program": "wireguard-netstack"}),
			manifest(object.KindStoreAccess, "wireguard-netstack", map[string]any{"program": "wireguard-netstack",
				"read": []string{"Status"}, "write": []string{"Status"}, "keys": true}),
			manifest(object.KindProgram, "tailscale", map[string]any{"artifact": refs["warren-tailscale"], "enabled": false}),
			manifest(object.KindLink, "ts", map[string]any{"program": "tailscale"}),
			manifest(object.KindAdmission, "ts", map[string]any{"program": "tailscale"}),
			manifest(object.KindProgram, "update", map[string]any{"artifact": refs["warren-update"], "args": []string{"serve"}}),
			manifest(object.KindService, "update", map[string]any{"program": "update", "protocols": []string{"warren-update/2"},
				"allow": []string{"update@*"}, "reach": []string{"update@*"}}),
			manifest(object.KindStoreAccess, "update", map[string]any{"program": "update", "read": []string{"Distribution", "Program"}, "apply": true}),
		)
	}
	var out bytes.Buffer
	enc := yaml.NewEncoder(&out)
	enc.SetIndent(2)
	for _, d := range docs {
		// Use the JSON field names shared by signed objects and headers.
		raw, err := json.Marshal(d)
		if err != nil {
			return nil, err
		}
		var fields map[string]any
		if err := json.Unmarshal(raw, &fields); err != nil {
			return nil, err
		}
		if err := enc.Encode(fields); err != nil {
			return nil, err
		}
	}
	if err := enc.Close(); err != nil {
		return nil, err
	}
	if _, err := bundle.ParseManifest(map[string][]byte{bundle.ManifestName: out.Bytes()}); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

func manifest(kind, name string, spec any) map[string]any {
	group, _ := object.Group(kind)
	return map[string]any{"apiVersion": group, "kind": kind, "metadata": map[string]string{"name": name}, "spec": spec}
}

type Signed struct {
	Manifest            *bundle.Manifest
	Document, Signature []byte
	Signer              bundle.TrustKey
}

// Load reads a named release preset, a local manifest or an HTTPS URL.
func Load(ctx context.Context, source, platform, pin string, trust *bundle.Trust) (Signed, error) {
	var p Signed
	want := bundle.Want{Platform: platform}
	if source == "" {
		source = Default(platform)
	}
	if source == "" {
		return p, errors.New("no default preset for the platform")
	}
	named := false
	if _, ok := variants[source]; ok {
		named = true
		want.Name, want.Version = source, version.Published
		file := Filename(source, platform)
		if dir := os.Getenv("WARREN_PRESET_DIR"); dir != "" {
			source = filepath.Join(dir, file)
		} else {
			source = release + version.Published + "/" + file
		}
	}
	doc, err := read(ctx, source, bundle.MaxManifest)
	if err != nil {
		if named && version.Version != version.Published {
			return p, fmt.Errorf("%w (this is a development build, %s, so the named preset is looked up in release %s, which may not be published; set WARREN_PRESET_DIR or pass a preset file)", err, version.Version, version.Published)
		}
		return p, err
	}
	sig, err := read(ctx, source+".minisig", 16<<10)
	if err != nil {
		return p, err
	}
	if pin != "" && fileHash(doc) != pin {
		return p, errors.New("preset does not match --sha256")
	}
	p.Manifest, p.Signer, err = bundle.VerifyPreset(doc, sig, trust, want)
	p.Document, p.Signature = doc, sig
	return p, err
}

func fileHash(data []byte) string {
	h, _ := fsutil.SHA256Reader(bytes.NewReader(data))
	return h
}

func read(ctx context.Context, source string, limit int64) ([]byte, error) {
	var reader io.ReadCloser
	if strings.Contains(source, "://") {
		policy := artifact.Policy{}
		u, err := policy.Check(source)
		if err != nil {
			return nil, err
		}
		client := http.Client{Timeout: 30 * time.Second, CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) > 5 {
				return errors.New("too many preset redirects")
			}
			_, err := policy.Check(req.URL.String())
			return err
		}}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
		if err != nil {
			return nil, err
		}
		res, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		if res.StatusCode != http.StatusOK {
			res.Body.Close()
			return nil, fmt.Errorf("preset download: %s", res.Status)
		}
		reader = res.Body
	} else {
		f, err := os.Open(source)
		if err != nil {
			return nil, err
		}
		reader = f
	}
	defer reader.Close()
	b, err := io.ReadAll(io.LimitReader(reader, limit+1))
	if int64(len(b)) > limit {
		return nil, errors.New("preset file exceeds size limit")
	}
	return b, err
}

// Resolve finds verified artifacts by digest in an input directory or the
// local store before using HTTPS fallback. Store writes always verify bytes.
func Resolve(ctx context.Context, h bundle.Header, platform, directory, embedded string, store *artifact.Store, policy artifact.Policy) (map[string]string, error) {
	paths := map[string]string{}
	for _, a := range h.Artifacts {
		if a.Platform != platform {
			continue
		}
		name := Binary(a.Name, platform)
		p, err := resolve(ctx, a, name, []string{directory, embedded}, store, policy)
		if err != nil {
			return nil, fmt.Errorf("artifact %s: %w", a.Name, err)
		}
		paths[a.Name] = p
	}
	return paths, nil
}

func resolve(ctx context.Context, a bundle.Artifact, name string, dirs []string, store *artifact.Store, policy artifact.Policy) (string, error) {
	for _, dir := range dirs {
		if dir == "" {
			continue
		}
		for _, candidate := range []string{filepath.Join(dir, a.SHA256, name), filepath.Join(dir, a.SHA256), filepath.Join(dir, name)} {
			info, err := os.Stat(candidate)
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				return "", err
			}
			if !info.Mode().IsRegular() {
				continue
			}
			f, err := os.Open(candidate) // fsutil:ok the stat only filters; the bytes opened are hashed against the artifact's digest
			if err != nil {
				return "", err
			}
			defer f.Close()
			hash, err := fsutil.SHA256Reader(f)
			if err != nil {
				return "", err
			}
			if hash != a.SHA256 {
				return "", artifact.ErrMismatch
			}
			if _, err := f.Seek(0, io.SeekStart); err != nil {
				return "", err
			}
			if _, err := store.Put(a.SHA256, name, f, artifact.MaxSize); err != nil {
				return "", err
			}
			return store.Verify(a.SHA256)
		}
	}
	if p, err := store.Verify(a.SHA256); err == nil {
		return p, nil
	} else if !errors.Is(err, artifact.ErrNotFound) {
		return "", err
	}
	lastErr := errors.New("verified bytes unavailable")
	for _, u := range a.URLs {
		err := policy.Fetch(ctx, u, a.SHA256, func(r io.Reader) error {
			_, err := store.Put(a.SHA256, name, r, artifact.MaxSize)
			return err
		})
		if err == nil {
			return store.Verify(a.SHA256)
		}
		lastErr = err
	}
	return "", lastErr
}
