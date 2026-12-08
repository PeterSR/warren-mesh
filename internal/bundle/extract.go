package bundle

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
)

// Bundle is a verified bundle.
type Bundle struct {
	// SHA256 is the hex hash of the bundle file.
	SHA256   string
	Manifest *Manifest
	// Signer is the key that signed warren.yaml, if the bundle is signed.
	Signer *TrustKey
	// Files are the regular files of the bundle, Dirs its directories
	// (implied by the files, the root as "").
	Files map[string]bool
	Dirs  map[string]bool
	// Dir is where the bundle was extracted ("" when only read).
	Dir string
}

// Options say what a bundle must be.
type Options struct {
	// SHA256 is the expected hex hash of the file. Required.
	SHA256 string
	// Want must match the header.
	Want Want
	// Trust verifies a signed bundle. A signed bundle (one carrying
	// warren.yaml.minisig) is refused when no key in it made the
	// signature.
	Trust *Trust
	// RequireSigned refuses an unsigned bundle (a preset).
	RequireSigned bool
	// FreeBytes, when set, reports the free space of the extraction
	// filesystem; extraction stops with ErrNoSpace before writing more than
	// fits (leaving SpaceMargin).
	FreeBytes func() (uint64, error)
}

// SpaceMargin is the free space left over after an extraction.
const SpaceMargin = 64 << 20

// NoSpaceError says the extraction would not fit. It is not ErrInvalid: the
// bundle is fine, the disk is full, and a later try may work.
type NoSpaceError struct{ Need, Margin, Free uint64 }

func (e *NoSpaceError) Error() string {
	return fmt.Sprintf("bundle needs %d bytes plus a margin of %d, %d are free", e.Need, e.Margin, e.Free)
}

// Read verifies and parses the bundle at path without extracting it.
func Read(path string, opt Options) (*Bundle, error) {
	return open(path, opt, "")
}

// Extract verifies the bundle at path and extracts it to
// <root>/<sha256>/: into a private staging directory under root first,
// published with one rename once everything checked out. Staging left by
// an earlier attempt is removed first. An already published directory is
// reused after the bundle itself is verified again.
func Extract(path, root string, opt Options) (*Bundle, error) {
	if err := os.MkdirAll(root, 0o700); err != nil {
		return nil, err
	}
	if err := fsutil.CheckPrivateDir(root); err != nil {
		return nil, fmt.Errorf("bundle directory: %w", err)
	}
	CleanStaging(root)
	return open(path, opt, root)
}

// CleanStaging removes staging directories left by interrupted extractions.
func CleanStaging(root string) {
	ents, _ := os.ReadDir(root)
	for _, e := range ents {
		if strings.HasPrefix(e.Name(), ".staging-") {
			_ = os.RemoveAll(filepath.Join(root, e.Name()))
		}
	}
}

func open(path string, opt Options, root string) (*Bundle, error) {
	if b, err := hex.DecodeString(opt.SHA256); err != nil || len(b) != sha256.Size {
		return nil, invalidf("expected sha256 %q", opt.SHA256)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, invalidf("%s is not a regular file", path)
	}
	if info.Size() > MaxCompressed {
		return nil, invalidf("bundle of %d bytes, at most %d", info.Size(), MaxCompressed)
	}
	// The hash first: no byte of an unverified bundle is parsed.
	sum, err := fsutil.SHA256Reader(io.LimitReader(f, MaxCompressed+1))
	if err != nil {
		return nil, err
	}
	if sum != opt.SHA256 {
		return nil, mismatchf("bundle hashes to %s, not %s", sum, opt.SHA256)
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	b := &Bundle{SHA256: sum, Files: map[string]bool{}, Dirs: map[string]bool{"": true}}
	var dest, staging string
	if root != "" {
		dest = filepath.Join(root, sum)
		if fi, err := os.Lstat(dest); err == nil {
			if !fi.IsDir() {
				return nil, fmt.Errorf("%s exists and is not a directory", dest)
			}
			staging = "" // published already: read only, then reuse
		} else if errors.Is(err, os.ErrNotExist) {
			var rnd [8]byte
			_, _ = rand.Read(rnd[:])
			staging = filepath.Join(root, ".staging-"+hex.EncodeToString(rnd[:]))
			if err := os.Mkdir(staging, 0o700); err != nil {
				return nil, err
			}
		} else {
			return nil, err
		}
	}
	ok := false
	defer func() {
		if !ok && staging != "" {
			_ = os.RemoveAll(staging)
		}
	}()
	// The second pass hashes again what it reads, so the file cannot change
	// between the check and the extraction unnoticed.
	h := sha256.New()
	manifests, sig, err := b.scan(io.TeeReader(f, h), staging, opt.FreeBytes)
	if err != nil {
		return nil, err
	}
	if _, err := io.Copy(h, f); err != nil {
		return nil, err
	}
	if hex.EncodeToString(h.Sum(nil)) != opt.SHA256 {
		return nil, mismatchf("bundle changed while it was read")
	}
	if sig != nil {
		signer, err := opt.Trust.Verify(manifests[ManifestName], sig)
		if err != nil {
			return nil, err
		}
		b.Signer = &signer
		// A signed bundle is a preset: the signature covers warren.yaml
		// only, so nothing else may come with it.
		if len(b.Files) != 2 || len(manifests) != 1 {
			return nil, invalidf("a signed bundle carries only %s and %s", ManifestName, SignatureName)
		}
	} else if opt.RequireSigned {
		return nil, invalidf("bundle is not signed")
	}
	m, err := ParseManifest(manifests)
	if err != nil {
		return nil, err
	}
	if err := m.Header.matches(opt.Want); err != nil {
		return nil, err
	}
	if err := m.ProgramPaths(b.Files, b.Dirs); err != nil {
		return nil, err
	}
	b.Manifest = m
	if root == "" {
		ok = true
		return b, nil
	}
	if staging != "" {
		if err := fsutil.SyncDir(staging); err != nil {
			return nil, err
		}
		if err := os.Rename(staging, dest); err != nil {
			if _, serr := os.Lstat(dest); serr != nil {
				return nil, err
			}
			// Another extraction published the same bytes first.
		} else {
			staging = ""
			if err := fsutil.SyncDir(root); err != nil {
				return nil, err
			}
		}
	}
	if err := checkTree(dest, b.Files); err != nil {
		return nil, err
	}
	b.Dir = dest
	ok = true
	return b, nil
}

// writeError marks a failure of the destination, as opposed to the bundle.
type writeError struct{ err error }

func (e *writeError) Error() string { return e.err.Error() }
func (e *writeError) Unwrap() error { return e.err }

type errWriter struct{ w io.Writer }

func (e errWriter) Write(p []byte) (int, error) {
	n, err := e.w.Write(p)
	if err != nil {
		err = &writeError{err}
	}
	return n, err
}

// copyBody copies size bytes of a tar entry to dst; a failure of dst is a
// *writeError, any other is the reader's.
func copyBody(dst io.Writer, src io.Reader, size int64) (int64, error) {
	return io.CopyN(errWriter{dst}, src, size)
}

// counter bounds what the gzip stream expands to.
type counter struct {
	r io.Reader
	n int64
}

func (c *counter) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	if c.n > MaxExpanded {
		return n, invalidf("bundle expands beyond %d bytes", int64(MaxExpanded))
	}
	return n, err
}

// scan walks the tar stream: it checks every entry, keeps the manifest files
// and the signature in memory, and writes regular files below staging when
// staging is set.
func (b *Bundle) scan(r io.Reader, staging string, freeBytes func() (uint64, error)) (map[string][]byte, []byte, error) {
	zr, err := gzip.NewReader(r)
	if err != nil {
		return nil, nil, invalidf("not gzip: %v", err)
	}
	defer zr.Close()
	tr := tar.NewReader(&counter{r: zr})
	manifests := map[string][]byte{}
	var sig []byte
	lower := map[string]string{} // lowercased path -> "f" (file) or "d" (dir)
	entries, manifestBytes := 0, 0
	var expanded, written int64
	var free uint64
	haveFree := false
	claim := func(p string, dir bool) error {
		kind := "f"
		if dir {
			kind = "d"
		}
		lp := strings.ToLower(p)
		if prev, ok := lower[lp]; ok {
			if prev == "d" && dir {
				return nil // a directory may be listed more than once
			}
			return invalidf("%q is listed twice or differs from another entry only by case", p)
		}
		// Every parent is a directory, never a file.
		parts := strings.Split(lp, "/")
		for i := 1; i < len(parts); i++ {
			parent := strings.Join(parts[:i], "/")
			if lower[parent] == "f" {
				return invalidf("%q is below the file %q", p, parent)
			}
			lower[parent] = "d"
		}
		lower[lp] = kind
		return nil
	}
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			if errors.Is(err, ErrInvalid) {
				return nil, nil, err
			}
			return nil, nil, invalidf("tar: %v", err)
		}
		entries++
		if entries > MaxFiles {
			return nil, nil, invalidf("more than %d entries", MaxFiles)
		}
		switch hdr.Typeflag {
		case tar.TypeDir:
			p, err := entryName(hdr.Name, true)
			if err != nil {
				return nil, nil, err
			}
			if p == "" {
				continue
			}
			if err := claim(p, true); err != nil {
				return nil, nil, err
			}
			b.addDirs(p, true)
			continue
		case tar.TypeReg:
		default:
			return nil, nil, invalidf("%q is not a regular file (type %q)", hdr.Name, hdr.Typeflag)
		}
		p, err := entryName(hdr.Name, false)
		if err != nil {
			return nil, nil, err
		}
		if err := claim(p, false); err != nil {
			return nil, nil, err
		}
		// Sizes are bounded in total, not only by the compressed stream:
		// a sparse entry expands without consuming input.
		expanded += hdr.Size
		if hdr.Size < 0 || expanded > MaxExpanded {
			return nil, nil, invalidf("%q has size %d; the bundle expands beyond %d bytes", p, hdr.Size, int64(MaxExpanded))
		}
		b.Files[p] = true
		b.addDirs(p, false)
		root := !strings.Contains(p, "/")
		keep := root && (IsManifest(p) || p == SignatureName)
		var buf *bytes.Buffer
		if keep {
			manifestBytes += int(hdr.Size)
			if manifestBytes > MaxManifest+4096 {
				return nil, nil, invalidf("manifest files over %d bytes", MaxManifest)
			}
			buf = &bytes.Buffer{}
		}
		w := io.Discard
		var out *os.File
		if staging != "" && freeBytes != nil {
			if !haveFree {
				f, err := freeBytes()
				if err != nil {
					return nil, nil, err
				}
				free, haveFree = f, true
			}
			written += hdr.Size
			if uint64(written)+SpaceMargin > free {
				return nil, nil, &NoSpaceError{Need: uint64(written), Margin: SpaceMargin, Free: free}
			}
		}
		if staging != "" {
			dst := filepath.Join(staging, filepath.FromSlash(p))
			if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
				return nil, nil, err
			}
			mode := os.FileMode(0o600)
			if hdr.Mode&0o111 != 0 {
				mode = 0o700
			}
			out, err = os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
			if err != nil {
				return nil, nil, err
			}
			w = out
		}
		if buf != nil {
			w = io.MultiWriter(w, buf)
		}
		n, err := copyBody(w, tr, hdr.Size)
		if out != nil {
			if err == nil {
				if serr := out.Sync(); serr != nil {
					err = &writeError{serr}
				}
			}
			if cerr := out.Close(); err == nil && cerr != nil {
				err = &writeError{cerr}
			}
		}
		if err != nil {
			var we *writeError
			if errors.As(err, &we) {
				// Local disk trouble says nothing about the bundle: not
				// invalid, so it is retried.
				return nil, nil, we.err
			}
			if errors.Is(err, ErrInvalid) {
				return nil, nil, err
			}
			return nil, nil, invalidf("%q: %v", p, err)
		}
		if n != hdr.Size {
			return nil, nil, invalidf("%q is short", p)
		}
		if keep {
			if p == SignatureName {
				sig = buf.Bytes()
			} else {
				manifests[p] = buf.Bytes()
			}
		}
	}
	if _, ok := manifests[ManifestName]; !ok {
		return nil, nil, invalidf("%s is missing", ManifestName)
	}
	return manifests, sig, nil
}

func (b *Bundle) addDirs(p string, self bool) {
	parts := strings.Split(p, "/")
	n := len(parts)
	if !self {
		n--
	}
	for i := 1; i <= n; i++ {
		b.Dirs[strings.Join(parts[:i], "/")] = true
	}
}

// checkTree confirms a published directory holds the bundle's files as
// regular files (not links), so a reused directory is what it claims.
func checkTree(dir string, files map[string]bool) error {
	for p := range files {
		fi, err := os.Lstat(filepath.Join(dir, filepath.FromSlash(p)))
		if err != nil {
			return fmt.Errorf("extracted bundle %s: %w", dir, err)
		}
		if !fi.Mode().IsRegular() {
			return fmt.Errorf("extracted bundle %s: %s is not a regular file", dir, p)
		}
	}
	return nil
}

func relativePath(h *Header, spec json.RawMessage) bool {
	var s struct {
		Path string `json:"path"`
	}
	_ = json.Unmarshal(spec, &s)
	return s.Path != "" && h.Classify(s.Path) == PathRelative
}
