// Package artifact is the content-addressed file store shared by every mesh
// on a machine: `<lib>/sha256/<hex>/<name>`,
// coordinated by `<lib>/lock`. A file is published only once its bytes hash
// to its name, so a reader that finds an entry has the bytes the hash names
// (it still re-verifies before running anything). Garbage collection keeps
// whatever any mesh lists in `<lib>/refs/<mesh>`.
//
// Concurrency rules, which keep one mesh's collection from removing what
// another mesh is about to use:
//
//   - `<lib>/lock` is held for the whole of a collection, for every refs
//     write and for every publish or lookup that hands out a path. A path
//     handed out by Put or Use is first claimed for the caller's mesh in
//     `<lib>/refs/<mesh>.claims` in the same lock hold, so a collection can
//     not run between "stored" and "listed".
//   - A claim lasts ClaimTTL. The mesh's own refs file (rewritten from its
//     committed state) takes over once the objects naming the artifact are
//     committed; the claim covers the gap, including a crash in it.
//   - Nothing younger than MinAge is ever removed, which covers a store
//     that crashed after the rename and before the claim was written (the
//     claim is written first, so this only matters for stores by callers
//     without a mesh).
//   - A refs file that is not a regular file, or holds a line that is not a
//     reference, stops the collection (nothing is removed) instead of being
//     skipped: a reference that can not be read is kept.
//   - Refs name artifacts by digest only. A path never appears in a refs
//     file, and the collection only removes `<lib>/sha256/<64 hex>`.
package artifact

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/grammar"
	"go.yaml.in/yaml/v3"

	"github.com/warren-mesh/warren-mesh/sdk/go/fetch"
	"github.com/warren-mesh/warren-mesh/sdk/go/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
)

// Limits and defaults.
const (
	// MaxSize bounds one artifact, the same as a bundle.
	MaxSize = store.MaxArtifactSize
	// KeepUnreferenced is how long an unreferenced artifact stays.
	KeepUnreferenced = 7 * 24 * time.Hour
	// Cap is the size the store is brought under by removing unreferenced
	// artifacts, oldest first, even before KeepUnreferenced.
	Cap = 5 << 30
	// DefaultName is the file name of an artifact fetched by hash alone.
	DefaultName = fetch.DefaultName
	// MinAge is how long a stored artifact is safe from collection whatever
	// the references say.
	MinAge = time.Hour
	// ClaimTTL is how long the claim that a store or lookup makes for its
	// mesh lasts without the mesh's own refs naming the artifact.
	ClaimTTL = 24 * time.Hour
	// maxRefsFile bounds a refs file; anything larger is not read.
	maxRefsFile = 4 << 20
	// maxClaims bounds one mesh's claims file; the oldest go first.
	maxClaims = 20000
	// maxSeedFile bounds a supervisor seed read by a collection.
	maxSeedFile = 1 << 20
)

// minAge is MinAge; tests lower it to exercise claims alone.
var minAge = MinAge

var (
	// ErrNotFound: no such artifact.
	ErrNotFound = errors.New("artifact: not found")
	// ErrMismatch: the bytes do not hash to the name they were given for.
	ErrMismatch = fetch.ErrMismatch
)

// Store is one lib directory, used by one mesh when Mesh is set.
type Store struct {
	Dir string
	// Mesh is the mesh whose claims a Put or Use records. Empty for tools
	// that belong to no mesh (the artifact and bundle commands).
	Mesh string
	// State is that mesh's state directory, recorded in its refs file so a
	// collection can tell that the mesh was deleted.
	State string
	// Install is the ID of that install, recorded in its refs file beside
	// State. Empty means the one in the state directory, if any.
	Install string
}

// ParseRef reads `sha256:<hex>` or a bare hex digest and returns the hex.
func ParseRef(ref string) (string, error) { return store.ParseRef(ref) }

func validName(name string) bool { return fetch.ValidName(name) }

// Policy is the local fetch policy for artifact URLs (sdk/go/fetch).
type Policy = fetch.Policy

// NameOf is the file name a URL suggests, or DefaultName.
func NameOf(raw string) string { return fetch.NameOf(raw) }

func (s *Store) root() string { return filepath.Join(s.Dir, "sha256") }

func (s *Store) lock() (func(), error) { return s.Lock() }

// Lock takes `<lib>/lock`, waiting for another holder (another mesh's
// Warren, an installer, a collection) up to a minute. The file is a regular
// file this process creates; a symlink there is refused.
func (s *Store) Lock() (func(), error) {
	if err := fsutil.MkdirPrivate(s.Dir); err != nil {
		return nil, fmt.Errorf("artifact: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	unlock, err := fsutil.Lock(ctx, filepath.Join(s.Dir, "lock"))
	if err != nil {
		return nil, fmt.Errorf("artifact: %s: %w", s.Dir, err)
	}
	return unlock, nil
}

// Path returns the file of an artifact, or ErrNotFound. It does not hash
// the file: callers about to run or serve it verify what they read.
func (s *Store) Path(hexsum string) (string, error) {
	if _, err := ParseRef(hexsum); err != nil {
		return "", err
	}
	dir := filepath.Join(s.root(), hexsum)
	if err := s.checkRoot(); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", ErrNotFound
		}
		return "", err
	}
	if fi, err := os.Lstat(dir); errors.Is(err, os.ErrNotExist) {
		return "", ErrNotFound
	} else if err != nil {
		return "", err
	} else if !fi.IsDir() {
		return "", fmt.Errorf("artifact: %s is not a directory", dir)
	}
	ents, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return "", ErrNotFound
	}
	if err != nil {
		return "", err
	}
	for _, e := range ents {
		if e.Type().IsRegular() && validName(e.Name()) {
			return filepath.Join(dir, e.Name()), nil
		}
	}
	return "", ErrNotFound
}

// Has reports whether an artifact is present.
func (s *Store) Has(hexsum string) bool {
	_, err := s.Path(hexsum)
	return err == nil
}

// Verify returns the artifact's path after hashing it, claiming it as Use does.
func (s *Store) Verify(hexsum string) (string, error) {
	p, err := s.Use(hexsum)
	if err != nil {
		return "", err
	}
	got, err := fsutil.SHA256File(p)
	if err != nil {
		return "", err
	}
	if got != hexsum {
		return "", fmt.Errorf("%w: %s", ErrMismatch, p)
	}
	return p, nil
}

// Discard removes a stored artifact whose bytes no longer hash to its name
// (disk damage, a stray write), so that it is wanted and fetched again: Put
// keeps whatever is stored under a name. It hashes again under the lock and
// leaves intact bytes alone; it reports whether it removed anything.
func (s *Store) Discard(hexsum string) (bool, error) {
	if _, err := ParseRef(hexsum); err != nil {
		return false, err
	}
	unlock, err := s.lock()
	if err != nil {
		return false, err
	}
	defer unlock()
	p, err := s.Path(hexsum)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	got, err := fsutil.SHA256File(p)
	if err != nil {
		return false, err
	}
	if got == hexsum {
		return false, nil
	}
	if err := os.RemoveAll(filepath.Join(s.root(), hexsum)); err != nil {
		return false, err
	}
	return true, fsutil.SyncDir(s.root())
}

// checkRoot refuses a `<lib>/sha256` that is a symlink or not a directory:
// it is where everything the collection removes lives. A missing one is
// os.ErrNotExist.
func (s *Store) checkRoot() error {
	for _, dir := range []string{s.Dir, s.root()} {
		if err := fsutil.CheckPrivateDir(dir); errors.Is(err, os.ErrNotExist) {
			return err
		} else if err != nil {
			return fmt.Errorf("artifact: %w", err)
		}
	}
	return nil
}

// Put stores what r yields as the artifact hexsum under name. The bytes go
// to a private temporary file, are hashed as they are written and bounded by
// max (MaxSize when 0); only matching bytes are published, with one rename
// under the lock. An artifact already present is kept and r is not read to
// the end. Whatever path Put returns was claimed for s.Mesh and touched
// inside the same lock hold, so a collection by any mesh can not remove it
// before the caller's mesh lists it.
func (s *Store) Put(hexsum, name string, r io.Reader, max int64) (string, error) {
	if _, err := ParseRef(hexsum); err != nil {
		return "", err
	}
	if name == "" {
		name = DefaultName
	}
	if !validName(name) {
		return "", fmt.Errorf("artifact: name %q", name)
	}
	if max <= 0 || max > MaxSize {
		max = MaxSize
	}
	if p, err := s.Use(hexsum); err == nil {
		return p, nil
	} else if !errors.Is(err, ErrNotFound) {
		return "", err
	}
	if err := fsutil.MkdirPrivate(s.Dir, s.root()); err != nil {
		return "", fmt.Errorf("artifact: %w", err)
	}
	if err := s.checkRoot(); err != nil {
		return "", err
	}
	var rnd [8]byte
	_, _ = rand.Read(rnd[:])
	tmp := filepath.Join(s.root(), ".tmp-"+hex.EncodeToString(rnd[:]))
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o700)
	if err != nil {
		return "", err
	}
	defer os.Remove(tmp)
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(f, h), io.LimitReader(r, max+1))
	if err == nil && n > max {
		err = fmt.Errorf("artifact: larger than %d bytes", max)
	}
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return "", err
	}
	if got := hex.EncodeToString(h.Sum(nil)); got != hexsum {
		return "", fmt.Errorf("%w: got %s, want %s", ErrMismatch, got, hexsum)
	}
	unlock, err := s.lock()
	if err != nil {
		return "", err
	}
	defer unlock()
	if p, err := s.Path(hexsum); err == nil {
		s.touch(p)
		return p, s.claimLocked(hexsum)
	}
	// Claim first: a crash after this leaves a claim for nothing, never
	// bytes that no mesh has claimed.
	if err := s.claimLocked(hexsum); err != nil {
		return "", err
	}
	dir := filepath.Join(s.root(), hexsum)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", err
	}
	dst := filepath.Join(dir, name)
	if err := os.Rename(tmp, dst); err != nil {
		return "", err
	}
	s.touch(dst)
	if err := fsutil.SyncDir(dir); err != nil {
		return "", err
	}
	return dst, fsutil.SyncDir(s.root())
}

// Use returns the path of a stored artifact for a caller that is about to
// run, serve or list it: it claims it for s.Mesh and restarts its
// retention, under the lock. ErrNotFound when it is not stored.
func (s *Store) Use(hexsum string) (string, error) {
	if _, err := ParseRef(hexsum); err != nil {
		return "", err
	}
	unlock, err := s.lock()
	if err != nil {
		return "", err
	}
	defer unlock()
	p, err := s.Path(hexsum)
	if err != nil {
		return "", err
	}
	s.touch(p)
	return p, s.claimLocked(hexsum)
}

// touchEvery is how stale an artifact's use time may get before a use
// renews it: a small part of KeepUnreferenced. A use renews it no more
// often, because the daemon uses each Program's artifact on every
// reconcile, and each new time changes the file's change time, which makes
// every supervisor on the host hash the binary again (fsutil.SHA256FileCached
// keys its sums by it) on each of its inspections for a while.
const touchEvery = time.Hour

// touch marks a stored artifact as used now, so a put of bytes already
// present restarts its unreferenced retention. Best effort. A use time
// within touchEvery (and not in the future) is kept.
func (s *Store) touch(file string) {
	now := time.Now()
	if fi, err := os.Stat(file); err == nil {
		if age := now.Sub(fi.ModTime()); age >= 0 && age < touchEvery {
			return
		}
	}
	_ = os.Chtimes(file, now, now)               // fsutil:ok the artifact's use time is its mtime until it moves into the store's own index; touchEvery bounds how often this moves the ctime
	_ = os.Chtimes(filepath.Dir(file), now, now) // fsutil:ok same use time, on the artifact's directory
}

// PutFile stores a local file, named after it.
func (s *Store) PutFile(path string) (hexsum, stored string, err error) {
	if err := fsutil.CheckNotScript(path); err != nil {
		return "", "", err
	}
	hexsum, err = fsutil.SHA256File(path)
	if err != nil {
		return "", "", err
	}
	f, err := os.Open(path)
	if err != nil {
		return "", "", err
	}
	defer f.Close()
	name := filepath.Base(path)
	if !validName(name) {
		name = DefaultName
	}
	stored, err = s.Put(hexsum, name, f, MaxSize)
	return hexsum, stored, err
}

// refsDir is `<lib>/refs`, made when absent and refused when it is not a
// real directory.
func (s *Store) refsDir(create bool) (string, error) {
	dir := filepath.Join(s.Dir, "refs")
	if create {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return "", err
		}
	}
	if err := fsutil.CheckPrivateDir(dir); errors.Is(err, os.ErrNotExist) {
		return "", err
	} else if err != nil {
		return "", fmt.Errorf("artifact: %w", err)
	}
	return dir, nil
}

// ValidMesh reports whether name can be the name of a refs file: a mesh
// name (lower case DNS label) of at most 16 bytes.
func ValidMesh(name string) bool { return grammar.MeshName(name) }

func (s *Store) meshFile(mesh, suffix string) (string, error) {
	if !ValidMesh(mesh) {
		return "", fmt.Errorf("artifact: mesh name %q", mesh)
	}
	dir, err := s.refsDir(true)
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, mesh+suffix), nil
}

// A refs file is lines `sha256:<hex>`, optionally followed by a unix time
// (a claim, valid for ClaimTTL after it), blank lines, and `#` comments. The
// comment `# state <dir>` names the mesh's state directory.
func parseRefs(raw []byte, now time.Time) (refs map[string]bool, state string, err error) {
	refs = map[string]bool{}
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		switch {
		case line == "":
		case strings.HasPrefix(line, "# state "):
			state = strings.TrimPrefix(line, "# state ")
		case strings.HasPrefix(line, "#"):
		default:
			ref, stamp, timed := strings.Cut(line, " ")
			h, err := ParseRef(ref)
			if err != nil {
				return nil, "", fmt.Errorf("line %q is not a reference", line)
			}
			if timed {
				sec, err := strconv.ParseInt(strings.TrimSpace(stamp), 10, 64)
				if err != nil {
					return nil, "", fmt.Errorf("line %q has a bad time", line)
				}
				if now.Sub(time.Unix(sec, 0)) > ClaimTTL {
					continue
				}
			}
			refs[h] = true
		}
	}
	return refs, state, nil
}

func readRefsFile(path string) ([]byte, error) {
	raw, _, err := readRefsFileInfo(path)
	return raw, err
}

func readRefsFileInfo(path string) ([]byte, os.FileInfo, error) {
	raw, fi, err := fsutil.ReadSmallInfo(path, maxRefsFile)
	if err != nil {
		return nil, nil, fmt.Errorf("artifact: %w", err)
	}
	return raw, fi, nil
}

// seedDigests holds only the digest fields of a supervisor seed. A collection
// reads this much and no more, so a seed written by a newer supervisor (a new
// phase, a tightened rule, an added field) still names its binaries here.
// The yaml keys are the seed's; the same shape reads the JSON seeds of a
// supervisor switch record (field names match without case).
type seedDigests struct {
	Supervisor struct{ SHA256 string }
	Warren     struct {
		Current  struct{ SHA256 string }
		Previous struct{ SHA256 string }
	}
	Attempt *struct {
		Old struct{ SHA256 string }
		New struct{ SHA256 string }
	}
}

func (d *seedDigests) refs() []string {
	out := []string{d.Warren.Current.SHA256, d.Warren.Previous.SHA256, d.Supervisor.SHA256}
	if a := d.Attempt; a != nil {
		out = append(out, a.Old.SHA256, a.New.SHA256)
	}
	return out
}

// readStateFile reads a small regular file of a mesh's state directory. A
// missing file is (nil, nil), also one removed while it is read: a
// supervisor switch record is deleted when its switch completes. One that is
// not a regular file of at most maxSeedFile bytes is an error, so that
// nothing is collected on a guess. The file is checked once it is open
// (fsutil.ReadSmall), so a replacement racing the read cannot be mistaken
// for the file that was checked.
func readStateFile(path string) ([]byte, error) {
	raw, err := fsutil.ReadSmall(path, maxSeedFile)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("artifact: %w", err)
	}
	return raw, nil
}

// seedBinaries are the digests a mesh's state names: an open supervisor
// switch record (the old and new supervisor and Warren) and its supervisor
// seed (the running and previous Warren, the supervisor, and the old and new
// binary of an open attempt). Both are decoded leniently: only text that is
// not valid YAML or JSON stops the collection, never a field or value this
// build does not understand. A missing file names nothing.
//
// The switch record is read first. A switch writes it before it changes the
// seed and removes it once the new seed is in place, so a record that is
// gone when it is read means the seed read after it is the switch's result.
func seedBinaries(state string) ([]string, error) {
	return SeedBinaries(state)
}

// SeedBinaries is what a collection keeps for a mesh's state directory: the
// binaries its supervisor seed names and, while a supervisor switch is open,
// the old and new ones of the switch record. Daemons use it so that what they
// serve matches what the collection keeps.
func SeedBinaries(state string) ([]string, error) {
	var out []string
	path := filepath.Join(state, "supervisor-switch.json")
	raw, err := readStateFile(path)
	if err != nil {
		return nil, err
	}
	if raw != nil {
		var rec struct {
			Old *seedDigests
			New seedDigests
		}
		if !bytes.HasPrefix(bytes.TrimSpace(raw), []byte("{")) {
			return nil, fmt.Errorf("artifact: supervisor switch record %s is not an object", path)
		}
		var terr *json.UnmarshalTypeError
		if err := json.Unmarshal(raw, &rec); err != nil && !errors.As(err, &terr) {
			return nil, fmt.Errorf("artifact: supervisor switch record %s: %w", path, err)
		}
		if rec.Old != nil {
			out = append(out, rec.Old.refs()...)
		}
		out = append(out, rec.New.refs()...)
	}
	path = supervisor.SeedPath(state)
	if raw, err = readStateFile(path); err != nil {
		return nil, err
	} else if raw != nil {
		var d seedDigests
		var node yaml.Node
		if err := yaml.Unmarshal(raw, &node); err != nil {
			return nil, fmt.Errorf("artifact: seed %s: %w", path, err)
		}
		if node.Kind != yaml.DocumentNode || len(node.Content) != 1 || node.Content[0].Kind != yaml.MappingNode {
			return nil, fmt.Errorf("artifact: seed %s is not a mapping", path)
		}
		var terr *yaml.TypeError
		if err := node.Decode(&d); err != nil && !errors.As(err, &terr) {
			return nil, fmt.Errorf("artifact: seed %s: %w", path, err)
		}
		out = append(out, d.refs()...)
	}
	return out, nil
}

// claimLocked records hexes as claimed by s.Mesh now, dropping its expired
// claims. The caller holds the lock. A store without a mesh claims nothing.
func (s *Store) claimLocked(hexes ...string) error {
	if s.Mesh == "" {
		return nil
	}
	path, err := s.meshFile(s.Mesh, ".claims")
	if err != nil {
		return err
	}
	now := time.Now()
	// The mesh's own claims file is read leniently: bad lines and a file that
	// is oversize or not a regular file are dropped, never fatal, because it
	// is rewritten here and a stuck claim would stop every install.
	have := map[string]int64{}
	switch raw, err := fsutil.ReadSmall(path, 64<<20); {
	case err == nil:
		for _, line := range strings.Split(string(raw), "\n") {
			ref, stamp, ok := strings.Cut(strings.TrimSpace(line), " ")
			h, perr := ParseRef(ref)
			sec, serr := strconv.ParseInt(strings.TrimSpace(stamp), 10, 64)
			if ok && perr == nil && serr == nil && now.Sub(time.Unix(sec, 0)) <= ClaimTTL {
				have[h] = sec
			}
		}
	case errors.Is(err, os.ErrNotExist), errors.Is(err, fsutil.ErrNotRegular), errors.Is(err, fsutil.ErrTooLarge):
	default:
		return err
	}
	fresh := len(hexes) > 0
	for _, h := range hexes {
		if sec, ok := have[h]; !ok || now.Sub(time.Unix(sec, 0)) > ClaimTTL/4 {
			fresh = false
		}
	}
	if fresh {
		// Every claim was renewed recently: a lookup per reconcile pass
		// does not rewrite the file each time.
		return nil
	}
	for _, h := range hexes {
		have[h] = now.Unix()
	}
	keys := make([]string, 0, len(have))
	for h := range have {
		keys = append(keys, h)
	}
	slices.Sort(keys)
	if len(keys) > maxClaims {
		// Keep the newest claims.
		slices.SortStableFunc(keys, func(a, b string) int { return int(have[b] - have[a]) })
		keys = keys[:maxClaims]
		slices.Sort(keys)
	}
	var b strings.Builder
	for _, h := range keys {
		fmt.Fprintf(&b, "sha256:%s %d\n", h, have[h])
	}
	return fsutil.WriteAtomic(path, []byte(b.String()), 0o600)
}

func (s *Store) writeRefsLocked(mesh string, refs []string, union bool) error {
	path, err := s.meshFile(mesh, "")
	if err != nil {
		return err
	}
	set := map[string]bool{}
	if union {
		switch raw, err := readRefsFile(path); {
		case err == nil:
			old, _, perr := parseRefs(raw, time.Now())
			if perr != nil {
				return fmt.Errorf("artifact: %s: %w", path, perr)
			}
			set = old
		case errors.Is(err, os.ErrNotExist):
		default:
			return err
		}
	}
	for _, r := range refs {
		h, err := ParseRef(r)
		if err != nil {
			return err
		}
		set[h] = true
	}
	list := make([]string, 0, len(set))
	for h := range set {
		list = append(list, "sha256:"+h)
	}
	slices.Sort(list)
	var b strings.Builder
	if s.State != "" {
		if strings.ContainsAny(s.State, "\r\n") {
			return errors.New("artifact: state directory name")
		}
		b.WriteString("# state " + s.State + "\n")
		id, err := s.installID()
		if err != nil {
			return err
		}
		if id != "" {
			b.WriteString("# install " + id + "\n")
		}
	}
	for _, r := range list {
		b.WriteString(r + "\n")
	}
	return fsutil.WriteAtomic(path, []byte(b.String()), 0o600)
}

// WriteRefs replaces a mesh's reference list: the artifacts it must keep
// (committed and pinned Programs, applied bundles, its seed's binaries). It
// takes the lock, so a collection sees the old list or the new one.
func (s *Store) WriteRefs(mesh string, refs []string) error {
	unlock, err := s.lock()
	if err != nil {
		return err
	}
	defer unlock()
	return s.writeRefsLocked(mesh, refs, false)
}

// AddRefs adds to a mesh's reference list without dropping what is there.
// The installer uses it to list a seed's binaries before the mesh runs.
func (s *Store) AddRefs(mesh string, refs ...string) error {
	unlock, err := s.lock()
	if err != nil {
		return err
	}
	defer unlock()
	return s.writeRefsLocked(mesh, refs, true)
}

// DropRefs removes a mesh's refs file and claims: the mesh is gone (leave).
func (s *Store) DropRefs(mesh string) error {
	unlock, err := s.lock()
	if err != nil {
		return err
	}
	defer unlock()
	for _, suffix := range []string{"", ".claims"} {
		path, err := s.meshFile(mesh, suffix)
		if err != nil {
			return err
		}
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

// ErrNotOwner says a mesh's refs file does not belong to the install asked
// about, so Release took nothing.
var ErrNotOwner = errors.New("artifact: the refs file belongs to another install")

// Release is the end of a mesh on this host (uninstall): it removes the
// artifacts that only this mesh keeps, then its refs file and claims. What
// it removes is what the mesh's refs file, its live claims and the binaries
// its seed names list, minus everything any other mesh references; those stay
// for the collection that mesh runs.
//
// It acts only on its own install. The store's State must be the state
// directory the refs file records in its `# state` line, and the install ID
// (Install, else the state directory's) must equal the one in the refs file's
// `# install` line, else Release returns ErrNotOwner and changes nothing. A
// refs file without an install ID is from an install made before IDs and
// matches on the state path alone. A digest younger than MinAge is kept
// unless the mesh's own refs file or seed lists it; an expired claim alone
// names nothing. It takes the lock, and leaves the refs files in place when
// it fails, so a retry finds the same list. Nothing is made when the store
// has no refs directory. Release returns the digests it removed.
func (s *Store) Release(mesh string) ([]string, error) {
	if !ValidMesh(mesh) {
		return nil, fmt.Errorf("artifact: mesh name %q", mesh)
	}
	if s.State == "" {
		return nil, errors.New("artifact: release needs the mesh's state directory")
	}
	if _, err := s.refsDir(false); errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	unlock, err := s.lock()
	if err != nil {
		return nil, err
	}
	defer unlock()
	dir, err := s.refsDir(false)
	if err != nil {
		return nil, err
	}
	id, err := s.installID()
	if err != nil {
		return nil, err
	}
	own := map[string]bool{mesh: true, mesh + ".claims": true}
	now := time.Now()
	mine := map[string]bool{}   // digests this mesh lists or claims
	listed := map[string]bool{} // those its refs file or seed list, not only a claim
	for name := range own {
		raw, err := readRefsFile(filepath.Join(dir, name))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		refs, state, err := parseRefs(raw, now)
		if err != nil {
			return nil, fmt.Errorf("artifact: %s: %w", name, err)
		}
		if name == mesh {
			if err := checkRefsOwner(raw, state, s.State, id); err != nil {
				return nil, err
			}
		}
		for h := range refs {
			mine[h] = true
			if name == mesh {
				listed[h] = true
			}
		}
	}
	names, err := seedBinaries(s.State)
	if err != nil {
		return nil, err
	}
	for _, n := range names {
		if h, err := ParseRef(n); err == nil {
			mine[h] = true
			listed[h] = true
		}
	}
	others, err := s.referencedExcept(time.Now(), false, own)
	if err != nil {
		return nil, err
	}
	var removed []string
	if err := s.checkRoot(); err == nil {
		for _, h := range slices.Sorted(maps.Keys(mine)) {
			if others[h] {
				continue
			}
			p := filepath.Join(s.root(), h)
			fi, err := os.Lstat(p)
			if err != nil || !fi.IsDir() {
				continue
			}
			if !listed[h] && now.Sub(newestMod(p, fi)) < minAge {
				continue
			}
			if err := os.RemoveAll(p); err != nil {
				return removed, err
			}
			removed = append(removed, h)
		}
		if err := fsutil.SyncDir(s.root()); err != nil {
			return removed, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	for name := range own {
		if err := os.Remove(filepath.Join(dir, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return removed, err
		}
	}
	return removed, fsutil.SyncDir(dir)
}

// checkRefsOwner is ErrNotOwner unless a mesh's refs file (raw, recording
// state) was written for the install of state want with ID id.
func checkRefsOwner(raw []byte, state, want, id string) error {
	if state != want {
		return fmt.Errorf("%w: it records state %q, not %q", ErrNotOwner, state, want)
	}
	if have := refsInstall(raw); have != "" && have != id {
		return fmt.Errorf("%w: install ID differs", ErrNotOwner)
	}
	return nil
}

// CheckRelease is what Release would find to refuse, read-only: it returns
// ErrNotOwner when the mesh's refs file belongs to another state directory or
// install, and any other error that would stop Release for good (an entry of
// the refs directory that does not parse, a seed that cannot be read). Nil
// means Release has no permanent reason to fail.
func (s *Store) CheckRelease(mesh string) error {
	if !ValidMesh(mesh) {
		return fmt.Errorf("artifact: mesh name %q", mesh)
	}
	if s.State == "" {
		return errors.New("artifact: release needs the mesh's state directory")
	}
	if _, err := s.refsDir(false); errors.Is(err, os.ErrNotExist) {
		return nil
	}
	// A check changes nothing: the lock is taken only if its file is already
	// there, so a dry run never creates it.
	if _, err := os.Lstat(filepath.Join(s.Dir, "lock")); err == nil {
		unlock, err := s.lock()
		if err != nil {
			return err
		}
		defer unlock()
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	// Release refuses a bad sha256 directory on every try, so the check does.
	if err := s.checkRoot(); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	dir, err := s.refsDir(false)
	if err != nil {
		return err
	}
	id, err := s.installID()
	if err != nil {
		return err
	}
	own := map[string]bool{mesh: true, mesh + ".claims": true}
	now := time.Now()
	for name := range own {
		raw, err := readRefsFile(filepath.Join(dir, name))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		_, state, err := parseRefs(raw, now)
		if err != nil {
			return fmt.Errorf("artifact: %s: %w", name, err)
		}
		if name == mesh {
			if err := checkRefsOwner(raw, state, s.State, id); err != nil {
				return err
			}
		}
	}
	if _, err := seedBinaries(s.State); err != nil {
		return err
	}
	_, err = s.referencedExcept(now, false, own)
	return err
}

// Referenced is the union of every mesh's reference list and live claims.
// It fails, so that nothing is collected, if any entry of the refs
// directory is not a regular file or does not parse. Each mesh's supervisor
// seed (found through the state directory its refs file records) adds the
// binaries it names. A refs file whose state directory has been missing and
// whose own mtime is older than KeepUnreferenced belongs to a deleted mesh:
// it is left out (and removed when prune is set, with the lock held).
func (s *Store) Referenced() (map[string]bool, error) { return s.referenced(time.Now(), false) }

func (s *Store) referenced(now time.Time, prune bool) (map[string]bool, error) {
	return s.referencedExcept(now, prune, nil)
}

// referencedExcept is referenced without the refs and claims files named in
// skip (file names in the refs directory).
func (s *Store) referencedExcept(now time.Time, prune bool, skip map[string]bool) (map[string]bool, error) {
	out := map[string]bool{}
	dir, err := s.refsDir(false)
	if errors.Is(err, os.ErrNotExist) {
		return out, nil
	}
	if err != nil {
		return nil, err
	}
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, e := range ents {
		path := filepath.Join(dir, e.Name())
		if skip[e.Name()] {
			continue
		}
		if strings.HasPrefix(e.Name(), ".") {
			// A temporary file of an interrupted write: never authoritative.
			if prune {
				if info, err := e.Info(); err == nil && now.Sub(info.ModTime()) > time.Hour {
					_ = os.Remove(path)
				}
			}
			continue
		}
		raw, fi, err := readRefsFileInfo(path)
		if err != nil {
			return nil, err
		}
		refs, state, err := parseRefs(raw, now)
		if err != nil {
			return nil, fmt.Errorf("artifact: %s: %w", path, err)
		}
		if state != "" && filepath.IsAbs(state) {
			switch _, err := os.Lstat(state); {
			case errors.Is(err, os.ErrNotExist):
				// The mesh's state directory is missing. It may be a rename
				// in progress or a moved disk, so the file only counts as
				// stale once nothing has rewritten it for KeepUnreferenced:
				// a running mesh rewrites it at every collection.
				if now.Sub(fi.ModTime()) > KeepUnreferenced {
					if prune {
						_ = os.Remove(path)
					}
					continue
				}
			case err != nil:
				return nil, err
			default:
				names, err := seedBinaries(state)
				if err != nil {
					return nil, err
				}
				for _, n := range names {
					if h, err := ParseRef(n); err == nil {
						refs[h] = true
					}
				}
			}
		}
		for h := range refs {
			out[h] = true
		}
	}
	return out, nil
}

// GCResult says what a collection did.
type GCResult struct {
	Removed []string `json:"removed"`
	Kept    int      `json:"kept"`
	Bytes   int64    `json:"bytes"`
}

type entry struct {
	hex   string
	size  int64
	mtime time.Time
}

// GC removes unreferenced artifacts older than KeepUnreferenced, then more
// unreferenced ones, oldest first, while the store is above capBytes.
// Referenced artifacts, and anything younger than minAge, are never removed.
// It holds the lock throughout. Temporary files of interrupted puts older
// than an hour go too.
func (s *Store) GC(now time.Time, capBytes int64, extra ...string) (GCResult, error) {
	var res GCResult
	unlock, err := s.lock()
	if err != nil {
		return res, err
	}
	defer unlock()
	refs, err := s.referenced(now, true)
	if err != nil {
		return res, err
	}
	for _, r := range extra {
		if h, err := ParseRef(r); err == nil {
			refs[h] = true
		}
	}
	if err := s.checkRoot(); errors.Is(err, os.ErrNotExist) {
		return res, nil
	} else if err != nil {
		return res, err
	}
	ents, err := os.ReadDir(s.root())
	if err != nil {
		return res, err
	}
	var all []entry
	var total int64
	for _, e := range ents {
		p := filepath.Join(s.root(), e.Name())
		if strings.HasPrefix(e.Name(), ".tmp-") {
			if info, err := e.Info(); err == nil && now.Sub(info.ModTime()) > time.Hour {
				_ = os.Remove(p)
			}
			continue
		}
		// Only real directories named by a digest are ever touched.
		if _, err := ParseRef(e.Name()); err != nil || !e.IsDir() {
			continue
		}
		en := entry{hex: e.Name()}
		info, err := e.Info()
		if err != nil {
			continue
		}
		en.mtime = info.ModTime()
		files, _ := os.ReadDir(p)
		for _, f := range files {
			if fi, err := f.Info(); err == nil {
				en.size += fi.Size()
				if fi.ModTime().After(en.mtime) {
					en.mtime = fi.ModTime()
				}
			}
		}
		total += en.size
		all = append(all, en)
	}
	slices.SortFunc(all, func(a, b entry) int { return a.mtime.Compare(b.mtime) })
	for _, en := range all {
		if refs[en.hex] || now.Sub(en.mtime) < minAge {
			res.Kept++
			continue
		}
		if now.Sub(en.mtime) < KeepUnreferenced && total <= capBytes {
			res.Kept++
			continue
		}
		if err := os.RemoveAll(filepath.Join(s.root(), en.hex)); err != nil {
			return res, err
		}
		total -= en.size
		res.Removed = append(res.Removed, en.hex)
	}
	res.Bytes = total
	return res, fsutil.SyncDir(s.root())
}

// newestMod is the latest modification time of an artifact directory and the
// files in it, the age a collection goes by.
func newestMod(dir string, fi os.FileInfo) time.Time {
	t := fi.ModTime()
	files, _ := os.ReadDir(dir)
	for _, f := range files {
		if info, err := f.Info(); err == nil && info.ModTime().After(t) {
			t = info.ModTime()
		}
	}
	return t
}
