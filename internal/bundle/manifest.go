package bundle

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"regexp"
	"runtime"
	"slices"
	"strings"

	"go.yaml.in/yaml/v3"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/semver"
)

// File names at the root of a bundle.
const (
	ManifestName  = "warren.yaml"
	SignatureName = "warren.yaml.minisig"
	// Format is the one bundle format this binary reads.
	Format = 1
	// KindBundle is the kind of the header document.
	KindBundle = "Bundle"
)

// Limits of the header.
const (
	maxArtifacts = 256
	maxURLs      = 8
	maxURL       = 2048
	maxObjects   = 256
)

var (
	platformRE = regexp.MustCompile(`^[a-z0-9_]+/[a-z0-9_]+$`)
	nameRE     = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)
)

// IsManifest reports whether a root-level file name is a manifest file:
// warren.yaml or warren.<something>.yaml.
func IsManifest(name string) bool {
	if name == ManifestName {
		return true
	}
	mid, ok := strings.CutPrefix(name, "warren.")
	if !ok {
		return false
	}
	mid, ok = strings.CutSuffix(mid, ".yaml")
	return ok && mid != "" && !strings.Contains(mid, "/")
}

// Header is the first document of warren.yaml.
type Header struct {
	Kind       string     `json:"kind"`
	Format     int        `json:"format"`
	Name       string     `json:"name"`
	Version    string     `json:"version"`
	Platform   string     `json:"platform,omitempty"`
	Platforms  []string   `json:"platforms,omitempty"`
	Core       string     `json:"core,omitempty"`
	Supervisor string     `json:"supervisor,omitempty"`
	Artifacts  []Artifact `json:"artifacts,omitempty"`
}

// Artifact is a file outside the tarball, fetched by hash (peers first, then
// the URLs). Core and supervisor name an artifact by Name.
type Artifact struct {
	Name     string   `json:"name"`
	Platform string   `json:"platform"`
	SHA256   string   `json:"sha256"`
	URLs     []string `json:"urls,omitempty"`
}

// Ref is the artifact's reference form, `sha256:<hex>`.
func (a Artifact) Ref() string { return "sha256:" + a.SHA256 }

// HasPlatform reports whether the header covers platform.
func (h *Header) HasPlatform(p string) bool {
	return h.Platform == p || slices.Contains(h.Platforms, p)
}

// Classify applies ClassifyPath for every platform the header lists (the
// running one when it lists none): a path rooted but not absolute on any of
// them is invalid; otherwise the kind is the same on all.
func (h *Header) Classify(p string) PathKind {
	plats := h.Platforms
	if h.Platform != "" {
		plats = []string{h.Platform}
	}
	if len(plats) == 0 {
		return ClassifyPath(runtime.GOOS, p)
	}
	kind := PathRelative
	for i, plat := range plats {
		goos, _, _ := strings.Cut(plat, "/")
		k := ClassifyPath(goos, p)
		if k == PathInvalid {
			return PathInvalid
		}
		if i == 0 {
			kind = k
		} else if k != kind {
			return PathInvalid
		}
	}
	return kind
}

// ArtifactFor finds the artifact named name for platform.
func (h *Header) ArtifactFor(name, platform string) (Artifact, bool) {
	for _, a := range h.Artifacts {
		if a.Name == name && a.Platform == platform {
			return a, true
		}
	}
	return Artifact{}, false
}

func (h *Header) check() error {
	if h.Kind != KindBundle {
		return invalidf("the first document of %s must be kind %s", ManifestName, KindBundle)
	}
	if h.Format != Format {
		return invalidf("bundle format %d, this binary reads format %d", h.Format, Format)
	}
	if !nameRE.MatchString(h.Name) {
		return invalidf("bundle name %q is not a DNS label", h.Name)
	}
	if _, err := semver.Parse(h.Version); err != nil {
		return invalidf("bundle version %q: %v", h.Version, err)
	}
	if (h.Platform == "") == (len(h.Platforms) == 0) {
		return invalidf("a bundle names exactly one of platform and platforms")
	}
	plats := h.Platforms
	if h.Platform != "" {
		plats = []string{h.Platform}
	}
	if len(plats) > 16 {
		return invalidf("more than 16 platforms")
	}
	seen := map[string]bool{}
	for _, p := range plats {
		if !platformRE.MatchString(p) || seen[p] {
			return invalidf("platform %q is malformed or repeated", p)
		}
		seen[p] = true
	}
	if len(h.Artifacts) > maxArtifacts {
		return invalidf("more than %d artifacts", maxArtifacts)
	}
	type key struct{ name, platform string }
	arts := map[key]bool{}
	for _, a := range h.Artifacts {
		if !nameRE.MatchString(a.Name) {
			return invalidf("artifact name %q is not a DNS label", a.Name)
		}
		if !platformRE.MatchString(a.Platform) {
			return invalidf("artifact %s platform %q", a.Name, a.Platform)
		}
		if arts[key{a.Name, a.Platform}] {
			return invalidf("artifact %s is listed twice for %s", a.Name, a.Platform)
		}
		arts[key{a.Name, a.Platform}] = true
		if b, err := hex.DecodeString(a.SHA256); err != nil || len(b) != 32 || a.SHA256 != strings.ToLower(a.SHA256) {
			return invalidf("artifact %s sha256 %q is not 64 lowercase hex digits", a.Name, a.SHA256)
		}
		if len(a.URLs) > maxURLs {
			return invalidf("artifact %s lists more than %d urls", a.Name, maxURLs)
		}
		for _, u := range a.URLs {
			if err := CheckURL(u); err != nil {
				return invalidf("artifact %s: %v", a.Name, err)
			}
		}
	}
	for field, ref := range map[string]string{"core": h.Core, "supervisor": h.Supervisor} {
		if ref == "" {
			continue
		}
		if !nameRE.MatchString(ref) {
			return invalidf("%s %q must name an artifact", field, ref)
		}
		for _, p := range plats {
			if _, ok := arts[key{ref, p}]; !ok {
				return invalidf("%s %q has no artifact for %s", field, ref, p)
			}
		}
	}
	return nil
}

// CheckURL is the shape every artifact URL must have: absolute https with a
// host, no user information and no fragment.
func CheckURL(raw string) error {
	if len(raw) > maxURL {
		return fmt.Errorf("url longer than %d bytes", maxURL)
	}
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("url %q: %v", raw, err)
	}
	if u.Scheme != "https" || u.Host == "" || u.User != nil || u.Fragment != "" || u.Opaque != "" {
		return fmt.Errorf("url %q must be https with a host, no user and no fragment", raw)
	}
	return nil
}

// Manifest is a parsed bundle manifest: the header and the objects.
type Manifest struct {
	Header  Header
	Objects []object.Object
}

// ParseManifest reads the manifest files of a bundle, given by root-level
// name: warren.yaml (required; its first document is the header, the rest
// are objects) and any warren.*.yaml (objects only), in name order. Every
// object is checked as a Distribution's would be, and no identity may
// appear twice.
func ParseManifest(files map[string][]byte) (*Manifest, error) {
	total := 0
	for name, b := range files {
		if !IsManifest(name) {
			return nil, invalidf("%s is not a manifest file", name)
		}
		total += len(b)
	}
	if total > MaxManifest {
		return nil, invalidf("manifests of %d bytes, at most %d", total, MaxManifest)
	}
	main, ok := files[ManifestName]
	if !ok {
		return nil, invalidf("%s is missing", ManifestName)
	}
	docs, err := yamlDocs(ManifestName, main)
	if err != nil {
		return nil, err
	}
	if len(docs) == 0 {
		return nil, invalidf("%s has no header", ManifestName)
	}
	m := &Manifest{}
	if err := strictJSON(docs[0], &m.Header); err != nil {
		return nil, invalidf("%s header: %v", ManifestName, err)
	}
	if err := m.Header.check(); err != nil {
		return nil, err
	}
	names := make([]string, 0, len(files))
	for name := range files {
		if name != ManifestName {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	raws := docs[1:]
	for _, name := range names {
		more, err := yamlDocs(name, files[name])
		if err != nil {
			return nil, err
		}
		raws = append(raws, more...)
	}
	if len(raws) > maxObjects {
		return nil, invalidf("more than %d objects", maxObjects)
	}
	seen := map[object.Identity]bool{}
	for i, raw := range raws {
		o, err := object.ParseDistObject(raw)
		if err != nil {
			return nil, invalidf("object %d: %v", i+1, err)
		}
		id := object.Identity{Kind: o.Kind, Name: o.Metadata.Name}
		if seen[id] {
			return nil, invalidf("%s/%s appears twice", o.Kind, o.Metadata.Name)
		}
		seen[id] = true
		m.Objects = append(m.Objects, o)
	}
	return m, nil
}

// yamlDocs turns each non-empty YAML document into JSON. Duplicate keys
// and excessive aliasing are refused by the YAML decoder; keys must be
// strings.
func yamlDocs(name string, b []byte) ([]json.RawMessage, error) {
	dec := yaml.NewDecoder(bytes.NewReader(b))
	var out []json.RawMessage
	for i := 1; ; i++ {
		var doc any
		err := dec.Decode(&doc)
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return nil, invalidf("%s document %d: %v", name, i, err)
		}
		if doc == nil {
			continue
		}
		raw, err := json.Marshal(doc)
		if err != nil {
			return nil, invalidf("%s document %d: %v", name, i, err)
		}
		out = append(out, raw)
	}
}

func strictJSON(b []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return err
	}
	if dec.More() {
		return errors.New("trailing data")
	}
	return nil
}

// ProgramPaths checks the relative paths the objects name against the
// bundle's files: a Program's relative `path` must be a regular file of the
// bundle, and a relative `workdir` a directory of it (or the root). Both
// pass the containment rule. Absolute paths are left to the node.
func (m *Manifest) ProgramPaths(files map[string]bool, dirs map[string]bool) error {
	for _, o := range m.Objects {
		if o.Kind != object.KindProgram {
			continue
		}
		var spec struct {
			Path    string `json:"path"`
			Workdir string `json:"workdir"`
		}
		if err := json.Unmarshal(o.Spec, &spec); err != nil {
			return invalidf("Program/%s: %v", o.Metadata.Name, err)
		}
		for _, w := range [][2]string{{"path", spec.Path}, {"workdir", spec.Workdir}} {
			if m.Header.Classify(w[1]) == PathInvalid {
				return invalidf("Program/%s %s %q is rooted but not absolute on every platform of the bundle", o.Metadata.Name, w[0], w[1])
			}
		}
		if spec.Path != "" && m.Header.Classify(spec.Path) == PathRelative {
			if err := CheckPath(spec.Path); err != nil {
				return fmt.Errorf("in Program/%s path: %w", o.Metadata.Name, err)
			}
			if !files[spec.Path] {
				return invalidf("Program/%s path %q is not a file of the bundle", o.Metadata.Name, spec.Path)
			}
		}
		if spec.Workdir != "" && spec.Workdir != "." && m.Header.Classify(spec.Workdir) == PathRelative {
			if err := CheckPath(spec.Workdir); err != nil {
				return fmt.Errorf("in Program/%s workdir: %w", o.Metadata.Name, err)
			}
			if !dirs[spec.Workdir] {
				return invalidf("Program/%s workdir %q is not a directory of the bundle", o.Metadata.Name, spec.Workdir)
			}
		}
	}
	return nil
}

// PathKind classifies a Program path or workdir of a manifest.
type PathKind int

const (
	// PathRelative is inside the bundle's extracted directory.
	PathRelative PathKind = iota
	// PathAbsolute is absolute on the target platform and left to the node.
	PathAbsolute
	// PathInvalid is rooted with a slash or backslash without being absolute
	// on the target platform, or a Windows drive path on another platform:
	// refused, never read as relative.
	PathInvalid
)

// ClassifyPath is the one absolute-path rule, for the manifest check and for
// the node rewriting a Program into its bundle directory. goos is the
// target platform's runtime.GOOS value.
func ClassifyPath(goos, p string) PathKind {
	drive := len(p) >= 3 && p[1] == ':' && (p[2] == '\\' || p[2] == '/') &&
		(p[0] >= 'a' && p[0] <= 'z' || p[0] >= 'A' && p[0] <= 'Z')
	if goos == "windows" {
		switch {
		case drive, strings.HasPrefix(p, `\\`), strings.HasPrefix(p, "//"):
			return PathAbsolute
		case strings.HasPrefix(p, "/"), strings.HasPrefix(p, `\`):
			return PathInvalid
		}
		return PathRelative
	}
	switch {
	case drive, strings.HasPrefix(p, `\`):
		return PathInvalid
	case strings.HasPrefix(p, "/"):
		return PathAbsolute
	}
	return PathRelative
}
