package bundle

import (
	"archive/tar"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
)

// File is one file to put in a bundle.
type File struct {
	Name string
	Data []byte
	Exec bool
}

// CheckProgramScripts refuses a bundle whose manifest runs a script: a
// Program whose relative path is a file of the bundle starting with #!.
// Files the manifest does not run are not looked at, and a set without a
// manifest is left to Write and Read.
func CheckProgramScripts(files []File) error {
	data := map[string][]byte{}
	for _, f := range files {
		data[f.Name] = f.Data
	}
	if _, ok := data[ManifestName]; !ok {
		return nil
	}
	m, err := ParseManifest(map[string][]byte{ManifestName: data[ManifestName]})
	if err != nil {
		return nil
	}
	for _, o := range m.Objects {
		if o.Kind != object.KindProgram {
			continue
		}
		var spec struct {
			Path string `json:"path"`
		}
		if json.Unmarshal(o.Spec, &spec) != nil || spec.Path == "" || m.Header.Classify(spec.Path) != PathRelative {
			continue
		}
		if fsutil.IsScript(data[spec.Path]) {
			return fsutil.ScriptError(spec.Path)
		}
	}
	return nil
}

// Write writes a format 1 bundle of files: a gzip-compressed tar with
// regular files only, sorted by name, with fixed times and owners, so the
// same files always give the same bytes and hash. Every name passes the
// containment rule.
func Write(w io.Writer, files []File) error {
	files = slices.Clone(files)
	slices.SortFunc(files, func(a, b File) int { return strings.Compare(a.Name, b.Name) })
	seen := map[string]bool{}
	for _, f := range files {
		if err := CheckPath(f.Name); err != nil {
			return err
		}
		if seen[strings.ToLower(f.Name)] {
			return invalidf("%q is given twice or differs from another file only by case", f.Name)
		}
		seen[strings.ToLower(f.Name)] = true
	}
	zw, err := gzip.NewWriterLevel(w, gzip.BestCompression)
	if err != nil {
		return err
	}
	tw := tar.NewWriter(zw)
	for _, f := range files {
		mode := int64(0o644)
		if f.Exec {
			mode = 0o755
		}
		hdr := &tar.Header{Typeflag: tar.TypeReg, Name: f.Name, Size: int64(len(f.Data)), Mode: mode, Format: tar.FormatPAX}
		if err := tw.WriteHeader(hdr); err != nil {
			return err
		}
		if _, err := tw.Write(f.Data); err != nil {
			return err
		}
	}
	if err := tw.Close(); err != nil {
		return err
	}
	return zw.Close()
}

// ReadDir collects the files of a directory for Write. Links and anything
// else that is not a regular file or directory are refused, as are names
// the containment rule refuses.
func ReadDir(dir string) ([]File, error) {
	var out []File
	total := int64(0)
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(dir, p)
		if err != nil || rel == "." {
			return err
		}
		rel = filepath.ToSlash(rel)
		if err := CheckPath(rel); err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		if !d.Type().IsRegular() {
			return invalidf("%s is not a regular file", rel)
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		total += info.Size()
		if total > MaxExpanded || len(out) >= MaxFiles {
			return invalidf("the directory is larger than a bundle may be")
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		out = append(out, File{Name: rel, Data: data, Exec: info.Mode()&0o111 != 0})
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("bundle: %w", err)
	}
	return out, nil
}
