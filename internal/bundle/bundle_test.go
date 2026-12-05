package bundle

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const header = "kind: Bundle\nformat: 1\nname: bench\nversion: 1.2.0\nplatform: linux/amd64\n"

const program = "---\napiVersion: warren/v1\nkind: Program\nmetadata: {name: bench}\nspec: {path: bin/bench, args: [serve]}\n"

func sum(b []byte) string {
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

func write(t *testing.T, files []File) (string, string) {
	t.Helper()
	var buf bytes.Buffer
	if err := Write(&buf, files); err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(t.TempDir(), "b.tar.gz")
	if err := os.WriteFile(p, buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	return p, sum(buf.Bytes())
}

// rawTar writes a tar.gz from headers as given, bypassing every check, to
// play a hostile bundle.
func rawTar(t *testing.T, entries []tar.Header, data [][]byte) (string, string) {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	tw := tar.NewWriter(zw)
	for i := range entries {
		h := entries[i]
		if h.Format == 0 {
			h.Format = tar.FormatPAX
		}
		if err := tw.WriteHeader(&h); err != nil {
			t.Fatal(err)
		}
		if i < len(data) && data[i] != nil && h.Typeflag == tar.TypeReg {
			if _, err := tw.Write(data[i]); err != nil {
				t.Fatal(err)
			}
		}
	}
	tw.Close()
	zw.Close()
	p := filepath.Join(t.TempDir(), "b.tar.gz")
	os.WriteFile(p, buf.Bytes(), 0o600)
	return p, sum(buf.Bytes())
}

func good() []File {
	return []File{
		{Name: "warren.yaml", Data: []byte(header + program)},
		{Name: "bin/bench", Data: []byte("#!/bin/sh\n"), Exec: true},
		{Name: "warren.service.yaml", Data: []byte("apiVersion: warren/v1\nkind: Service\nmetadata: {name: bench}\nspec: {program: bench, allow: ['*@*']}\n")},
	}
}

func TestExtractPublishesVerifiedBundle(t *testing.T) {
	p, h := write(t, good())
	root := filepath.Join(t.TempDir(), "bundles")
	b, err := Extract(p, root, Options{SHA256: h, Want: Want{Name: "bench", Version: "1.2.0", Platform: "linux/amd64"}})
	if err != nil {
		t.Fatal(err)
	}
	if b.Dir != filepath.Join(root, h) || len(b.Manifest.Objects) != 2 {
		t.Fatalf("dir %s, %d objects", b.Dir, len(b.Manifest.Objects))
	}
	fi, err := os.Stat(filepath.Join(b.Dir, "bin", "bench"))
	if err != nil || fi.Mode().Perm() != 0o700 {
		t.Fatalf("bench: %v %v", fi, err)
	}
	// A second extraction reuses the published directory.
	if _, err := Extract(p, root, Options{SHA256: h}); err != nil {
		t.Fatal(err)
	}
	ents, _ := os.ReadDir(root)
	if len(ents) != 1 {
		t.Fatalf("root holds %d entries", len(ents))
	}
}

func refused(t *testing.T, what string, err error) {
	t.Helper()
	if err == nil || !errors.Is(err, ErrInvalid) {
		t.Fatalf("%s: got %v, want a refusal", what, err)
	}
}

// Nothing of a refused bundle is left behind.
func noTrace(t *testing.T, root string) {
	t.Helper()
	ents, _ := os.ReadDir(root)
	if len(ents) != 0 {
		var names []string
		for _, e := range ents {
			names = append(names, e.Name())
		}
		t.Fatalf("left behind: %v", names)
	}
}

func TestHostileEntriesRefused(t *testing.T) {
	m := []byte(header)
	reg := func(name string) tar.Header {
		return tar.Header{Typeflag: tar.TypeReg, Name: name, Size: 1, Mode: 0o644}
	}
	cases := map[string][]tar.Header{
		"traversal":          {reg("../evil")},
		"traversal inside":   {reg("a/../../evil")},
		"absolute":           {reg("/etc/passwd")},
		"dot component":      {reg("a/./b")},
		"backslash":          {reg(`a\..\b`)},
		"windows device":     {reg("bin/CON.txt")},
		"trailing dot":       {reg("bin/x.")},
		"colon":              {reg("C:x")},
		"unicode":            {reg("café")},
		"too deep":           {reg(strings.Repeat("d/", MaxDepth) + "f")},
		"symlink":            {{Typeflag: tar.TypeSymlink, Name: "link", Linkname: "/etc/passwd"}},
		"hardlink":           {{Typeflag: tar.TypeLink, Name: "hard", Linkname: "warren.yaml"}},
		"char device":        {{Typeflag: tar.TypeChar, Name: "dev", Devmajor: 1, Devminor: 3}},
		"block device":       {{Typeflag: tar.TypeBlock, Name: "blk"}},
		"fifo":               {{Typeflag: tar.TypeFifo, Name: "fifo"}},
		"duplicate":          {reg("x"), reg("x")},
		"case alias":         {reg("Bin"), reg("bin")},
		"file then below it": {reg("x"), reg("x/y")},
		"dir then file":      {{Typeflag: tar.TypeDir, Name: "x/"}, reg("x")},
	}
	for name, hdrs := range cases {
		t.Run(name, func(t *testing.T) {
			entries := append([]tar.Header{{Typeflag: tar.TypeReg, Name: "warren.yaml", Size: int64(len(m)), Mode: 0o644}}, hdrs...)
			data := [][]byte{m}
			for range hdrs {
				data = append(data, []byte("x"))
			}
			p, h := rawTar(t, entries, data)
			root := filepath.Join(t.TempDir(), "b")
			_, err := Extract(p, root, Options{SHA256: h})
			refused(t, name, err)
			noTrace(t, root)
		})
	}
}

func TestBadHashAndCorruptBytesRefused(t *testing.T) {
	p, h := write(t, good())
	root := filepath.Join(t.TempDir(), "b")
	other := strings.Repeat("0", 64)
	_, err := Extract(p, root, Options{SHA256: other})
	refused(t, "wrong hash", err)
	if !errors.Is(err, ErrMismatch) {
		t.Fatalf("wrong hash is not a mismatch: %v", err)
	}
	b, _ := os.ReadFile(p)
	b[len(b)/2] ^= 0xff
	os.WriteFile(p, b, 0o600)
	_, err = Extract(p, root, Options{SHA256: sum(b)})
	refused(t, "corrupt gzip", err)
	if errors.Is(err, ErrMismatch) {
		t.Fatalf("bytes that match their hash are a mismatch: %v", err)
	}
	_, err = Extract(p, root, Options{SHA256: h})
	refused(t, "corrupt bytes under the old hash", err)
	if !errors.Is(err, ErrMismatch) {
		t.Fatalf("damaged bytes are not a mismatch: %v", err)
	}
	noTrace(t, root)
}

func TestExpansionIsBounded(t *testing.T) {
	// A sparse-like claim: a header far beyond the limit.
	m := []byte(header)
	p, h := rawTar(t, []tar.Header{
		{Typeflag: tar.TypeReg, Name: "warren.yaml", Size: int64(len(m)), Mode: 0o644},
		{Typeflag: tar.TypeReg, Name: "big", Size: MaxExpanded + 1, Mode: 0o644},
	}, [][]byte{m})
	root := filepath.Join(t.TempDir(), "b")
	_, err := Extract(p, root, Options{SHA256: h})
	refused(t, "huge entry", err)
	noTrace(t, root)
	// Many entries.
	var hdrs []tar.Header
	var data [][]byte
	hdrs = append(hdrs, tar.Header{Typeflag: tar.TypeReg, Name: "warren.yaml", Size: int64(len(m)), Mode: 0o644})
	data = append(data, m)
	for i := 0; i < MaxFiles+1; i++ {
		hdrs = append(hdrs, tar.Header{Typeflag: tar.TypeReg, Name: "f" + hex.EncodeToString([]byte{byte(i >> 8), byte(i)}), Size: 0, Mode: 0o644})
		data = append(data, nil)
	}
	p, h = rawTar(t, hdrs, data)
	_, err = Extract(p, root, Options{SHA256: h})
	refused(t, "too many entries", err)
	noTrace(t, root)
}

func TestHugeManifestsAreRefused(t *testing.T) {
	big := header + "# " + strings.Repeat("x", MaxManifest) + "\n"
	p, h := write(t, []File{{Name: "warren.yaml", Data: []byte(big)}})
	_, err := Read(p, Options{SHA256: h})
	refused(t, "huge manifest", err)
	// Alias expansion in YAML.
	bomb := header + "---\na: &a [x,x,x,x,x,x,x,x,x]\nb: &b [*a,*a,*a,*a,*a,*a,*a,*a,*a]\nc: &c [*b,*b,*b,*b,*b,*b,*b,*b,*b]\nd: &d [*c,*c,*c,*c,*c,*c,*c,*c,*c]\ne: &e [*d,*d,*d,*d,*d,*d,*d,*d,*d]\nf: &f [*e,*e,*e,*e,*e,*e,*e,*e,*e]\ng: &g [*f,*f,*f,*f,*f,*f,*f,*f,*f]\n"
	p, h = write(t, []File{{Name: "warren.yaml", Data: []byte(bomb)}})
	_, err = Read(p, Options{SHA256: h})
	refused(t, "alias bomb", err)
}

func TestManifestRules(t *testing.T) {
	cases := map[string]string{
		"no header":         "apiVersion: warren/v1\nkind: Program\nmetadata: {name: x}\nspec: {path: /bin/x}\n",
		"unknown header":    header + "extra: 1\n",
		"format 2":          strings.Replace(header, "format: 1", "format: 2", 1),
		"bad version":       strings.Replace(header, "1.2.0", "v1", 1),
		"both platforms":    header + "platforms: [linux/arm64]\n",
		"unknown spec":      header + "---\napiVersion: warren/v1\nkind: Program\nmetadata: {name: x}\nspec: {path: /bin/x, bogus: 1}\n",
		"scope":             header + "---\napiVersion: warren/v1\nkind: Program\nmetadata: {name: x, scope: 'ed25519:AAAA'}\nspec: {path: /bin/x}\n",
		"node policy":       header + "---\napiVersion: warren/v1\nkind: NodePolicy\nmetadata: {name: node}\nspec: {accept: []}\n",
		"reserved ann":      header + "---\napiVersion: warren/v1\nkind: Program\nmetadata: {name: x, annotations: {warren/by: me}}\nspec: {path: /bin/x}\n",
		"twice":             header + "---\napiVersion: warren/v1\nkind: Program\nmetadata: {name: x}\nspec: {path: /bin/x}\n---\napiVersion: warren/v1\nkind: Program\nmetadata: {name: x}\nspec: {path: /bin/y}\n",
		"missing path":      header + "---\napiVersion: warren/v1\nkind: Program\nmetadata: {name: x}\nspec: {path: bin/nothere}\n",
		"escaping path":     header + "---\napiVersion: warren/v1\nkind: Program\nmetadata: {name: x}\nspec: {path: ../x}\n",
		"core w/o artifact": header + "core: warren\n",
		"http url":          header + "artifacts: [{name: a, platform: linux/amd64, sha256: " + strings.Repeat("a", 64) + ", urls: ['http://x/a']}]\n",
		"dup key":           header + "name: other\n",
	}
	for name, doc := range cases {
		t.Run(name, func(t *testing.T) {
			p, h := write(t, []File{{Name: "warren.yaml", Data: []byte(doc)}})
			_, err := Read(p, Options{SHA256: h})
			refused(t, name, err)
		})
	}
}

func TestWantMustMatch(t *testing.T) {
	p, h := write(t, good())
	for _, w := range []Want{{Name: "other"}, {Version: "1.3.0"}, {Platform: "darwin/arm64"}} {
		_, err := Read(p, Options{SHA256: h, Want: w})
		refused(t, "want", err)
	}
}

func TestPresetsNeedTrustedKey(t *testing.T) {
	pub, priv, err := GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	_, otherPriv, _ := GenerateKey()
	preset := []byte(header + "artifacts: [{name: warren, platform: linux/amd64, sha256: " + strings.Repeat("b", 64) + ", urls: ['https://example.org/warren']}]\ncore: warren\n")
	sig, err := Sign(priv, preset, "warren preset bench 1.2.0")
	if err != nil {
		t.Fatal(err)
	}
	trust, err := NewTrust(false, pub)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := VerifyPreset(preset, sig, trust, Want{Name: "bench", Version: "1.2.0", Platform: "linux/amd64"}); err != nil {
		t.Fatal(err)
	}
	// The same key in Warren's key form.
	k, _ := ParseTrustKey(pub)
	trust2, err := NewTrust(false, k.String())
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := VerifyPreset(preset, sig, trust2, Want{}); err != nil {
		t.Fatal(err)
	}
	otherSig, _ := Sign(otherPriv, preset, "x")
	_, _, err = VerifyPreset(preset, otherSig, trust, Want{})
	refused(t, "untrusted key", err)
	_, _, err = VerifyPreset(append([]byte("# x\n"), preset...), sig, trust, Want{})
	refused(t, "changed manifest", err)
	_, _, err = VerifyPreset(preset, []byte("garbage"), trust, Want{})
	refused(t, "garbage signature", err)
	_, _, err = VerifyPreset(preset, sig, &Trust{}, Want{})
	refused(t, "no trust", err)
	_, _, err = VerifyPreset(preset, sig, trust, Want{Version: "1.1.0"})
	refused(t, "stale version", err)

	// As a signed tarball, nothing else may come along.
	p, h := write(t, []File{{Name: "warren.yaml", Data: preset}, {Name: "warren.yaml.minisig", Data: sig}})
	b, err := Read(p, Options{SHA256: h, Trust: trust, RequireSigned: true})
	if err != nil || b.Signer == nil {
		t.Fatalf("signed bundle: %v", err)
	}
	p, h = write(t, []File{{Name: "warren.yaml", Data: preset}, {Name: "warren.yaml.minisig", Data: sig}, {Name: "extra", Data: []byte("x")}})
	_, err = Read(p, Options{SHA256: h, Trust: trust})
	refused(t, "extra file in a preset", err)
	p, h = write(t, []File{{Name: "warren.yaml", Data: preset}, {Name: "warren.yaml.minisig", Data: otherSig}})
	_, err = Read(p, Options{SHA256: h, Trust: trust})
	refused(t, "wrongly signed tarball", err)
	p, h = write(t, []File{{Name: "warren.yaml", Data: preset}})
	_, err = Read(p, Options{SHA256: h, Trust: trust, RequireSigned: true})
	refused(t, "unsigned preset", err)
}

func TestCoreDowngrade(t *testing.T) {
	if err := CheckCoreVersion("0.1.0", "0.2.0"); !errors.Is(err, ErrDowngrade) {
		t.Fatalf("downgrade: %v", err)
	}
	for _, v := range []string{"0.2.0", "0.3.0"} {
		if err := CheckCoreVersion(v, "0.2.0"); err != nil {
			t.Fatalf("%s: %v", v, err)
		}
	}
}

func TestCheckPath(t *testing.T) {
	for _, p := range []string{"a", "bin/warren", "a.b-c_d+e/f"} {
		if err := CheckPath(p); err != nil {
			t.Errorf("%q: %v", p, err)
		}
	}
	for _, p := range []string{"", "/a", "a//b", "a/", "..", "a/..", "./a", "nul", "LPT1.txt", "a b", "a:b", "a\x00"} {
		if err := CheckPath(p); err == nil {
			t.Errorf("%q accepted", p)
		}
	}
}

func TestClassifyPathRules(t *testing.T) {
	cases := []struct {
		goos, p string
		want    PathKind
	}{
		{"linux", "bin/x", PathRelative},
		{"linux", "/usr/bin/x", PathAbsolute},
		{"linux", `\srv\x`, PathInvalid},
		{"linux", `C:\x`, PathInvalid},
		{"linux", "C:/x", PathInvalid},
		{"darwin", "/usr/bin/x", PathAbsolute},
		{"darwin", `C:\x`, PathInvalid},
		{"windows", "bin/x", PathRelative},
		{"windows", `C:\x`, PathAbsolute},
		{"windows", "c:/x", PathAbsolute},
		{"windows", `\\host\share\x`, PathAbsolute},
		{"windows", "/usr/bin/x", PathInvalid},
		{"windows", `\x`, PathInvalid},
	}
	for _, c := range cases {
		if got := ClassifyPath(c.goos, c.p); got != c.want {
			t.Errorf("%s %q: %v, want %v", c.goos, c.p, got, c.want)
		}
	}
}

func TestAbsolutePathsFollowBundlePlatform(t *testing.T) {
	win := "kind: Bundle\nformat: 1\nname: tray\nversion: 1.0.0\nplatform: windows/amd64\n"
	prog := func(path string) string {
		return "---\napiVersion: warren/v1\nkind: Program\nmetadata: {name: tray}\nspec: {path: '" + path + "'}\n"
	}
	p, h := write(t, []File{{Name: "warren.yaml", Data: []byte(win + prog(`C:\Tools\tray.exe`))}})
	if _, err := Read(p, Options{SHA256: h}); err != nil {
		t.Fatalf("a windows bundle with a drive path: %v", err)
	}
	// Rooted without being absolute on windows is refused.
	p, h = write(t, []File{{Name: "warren.yaml", Data: []byte(win + prog("/usr/bin/tray"))}})
	_, err := Read(p, Options{SHA256: h})
	refused(t, "unix path in a windows bundle", err)
	// A linux bundle refuses the drive path.
	p, h = write(t, []File{{Name: "warren.yaml", Data: []byte(header + prog(`C:\Tools\tray.exe`))}})
	_, err = Read(p, Options{SHA256: h})
	refused(t, "drive path in a linux bundle", err)
	// Every listed platform must accept it.
	multi := "kind: Bundle\nformat: 1\nname: tray\nversion: 1.0.0\nplatforms: [linux/amd64, windows/amd64]\n"
	p, h = write(t, []File{{Name: "warren.yaml", Data: []byte(multi + prog("/usr/bin/tray"))}})
	_, err = Read(p, Options{SHA256: h})
	refused(t, "unix path in a two-platform bundle", err)
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("disk full") }

func TestWriterFailureIsNotInvalid(t *testing.T) {
	_, err := copyBody(failingWriter{}, strings.NewReader("data"), 4)
	if err == nil || errors.Is(err, ErrInvalid) {
		t.Fatalf("writer failure: %v", err)
	}
	var we *writeError
	if !errors.As(err, &we) {
		t.Fatalf("not marked as a write error: %v", err)
	}
	// A reader failure stays the reader's.
	_, err = copyBody(io.Discard, strings.NewReader("ab"), 4)
	if errors.As(err, &we) {
		t.Fatalf("short read marked as a write error: %v", err)
	}
}

func TestPresetRefusesInvalidPaths(t *testing.T) {
	pub, priv, _ := GenerateKey()
	trust, _ := NewTrust(false, pub)
	m := []byte(header + "---\napiVersion: warren/v1\nkind: Program\nmetadata: {name: x}\nspec: {path: 'C:\\x.exe'}\n")
	sig, _ := Sign(priv, m, "x")
	_, _, err := VerifyPreset(m, sig, trust, Want{})
	refused(t, "drive path in a linux preset", err)
}

func TestExtractStopsWhenFull(t *testing.T) {
	p, h := write(t, []File{{Name: "warren.yaml", Data: []byte(header)}, {Name: "bin/big", Data: make([]byte, 1<<20)}})
	root := filepath.Join(t.TempDir(), "r")
	_, err := Extract(p, root, Options{SHA256: h, FreeBytes: func() (uint64, error) { return 1 << 20, nil }})
	var ns *NoSpaceError
	if !errors.As(err, &ns) || errors.Is(err, ErrInvalid) {
		t.Fatalf("got %v", err)
	}
	if ents, _ := os.ReadDir(root); len(ents) != 0 {
		t.Fatalf("left %d entries", len(ents))
	}
	if _, err := Extract(p, root, Options{SHA256: h, FreeBytes: func() (uint64, error) { return 1 << 30, nil }}); err != nil {
		t.Fatal(err)
	}
}

func TestCheckProgramScripts(t *testing.T) {
	manifest := func(path string) File {
		return File{Name: ManifestName, Data: []byte(header + "---\napiVersion: warren/v1\nkind: Program\nmetadata: {name: bench}\nspec: {path: " + path + "}\n")}
	}
	script := File{Name: "run.sh", Data: []byte("#!/bin/sh\n"), Exec: true}
	elf := File{Name: "run", Data: []byte("\x7fELF"), Exec: true}
	if err := CheckProgramScripts([]File{manifest("run.sh"), script}); err == nil || !strings.Contains(err.Error(), "run.sh is a script (#!)") {
		t.Fatalf("script program: %v", err)
	}
	if err := CheckProgramScripts([]File{manifest("run"), elf, script}); err != nil {
		t.Fatalf("a script that no Program runs: %v", err)
	}
	if err := CheckProgramScripts([]File{script}); err != nil {
		t.Fatalf("no manifest: %v", err)
	}
}

// A development build (a pre-release of the release it works towards) can be
// moved to that release, and a development build is below it.
func TestCoreVersionWithDevBuild(t *testing.T) {
	dev := "0.1.1-dev.20261205170804.g0123456"
	for _, v := range []string{"0.1.1", "0.1.2", dev} {
		if err := CheckCoreVersion(v, dev); err != nil {
			t.Fatalf("%s over %s: %v", v, dev, err)
		}
	}
	if err := CheckCoreVersion("0.1.0", dev); !errors.Is(err, ErrDowngrade) {
		t.Fatalf("0.1.0 over %s: %v", dev, err)
	}
	if err := CheckCoreVersion(dev, "0.1.1"); !errors.Is(err, ErrDowngrade) {
		t.Fatalf("a dev build over its release: %v", err)
	}
}
