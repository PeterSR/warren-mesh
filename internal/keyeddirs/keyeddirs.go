// Package keyeddirs keeps directories keyed by name under one root, and
// removes them in two phases so that a directory is never deleted while a
// process that was using it is still alive.
//
// Retire moves <root>/<name> aside to <root>/.deleted-<name>-<n> and writes
// <root>/.deleted-<name>-<n>.wait, which lists the holders (opaque strings,
// say process or instance ids) alive at that moment. Sweep deletes a retired
// directory once none of its holders is alive, then its wait file. A name
// that is used again meanwhile starts a fresh directory and never waits for
// the old one's holders, because the old one has its own wait file.
//
// If the move fails (Windows, with open handles), the directory keeps its
// name and the wait file records the intent; Sweep retries the move, unless
// the name is wanted again by then, in which case the intent is dropped and
// the directory stays as it is.
//
// The state is the file system alone: a crash between the wait file and the
// move, or between the move and the sweep, is picked up by the next Sweep.
package keyeddirs

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
)

const (
	prefix = ".deleted-"
	suffix = ".wait"
)

// Set is the directories under one root.
type Set struct {
	root   string
	rename func(oldpath, newpath string) error // os.Rename, replaced in tests
}

// New is the set of directories under root. It makes nothing.
func New(root string) *Set { return &Set{root: root, rename: os.Rename} }

// Root is the directory the set's directories are under.
func (s *Set) Root() string { return s.root }

// Path is where the directory of name is.
func (s *Set) Path(name string) string { return filepath.Join(s.root, name) }

type pending struct {
	Name    string   `json:"name"`
	Holders []string `json:"holders"`
}

// ValidName reports whether name can key a directory: one plain path element
// that does not start with a dot, which is how retired directories are named.
func ValidName(name string) bool {
	return name != "" && !strings.HasPrefix(name, ".") && !strings.ContainsAny(name, `/\`+"\x00") && name == filepath.Base(name)
}

func (s *Set) waitPath(base string) string { return filepath.Join(s.root, base+suffix) }

// Retire starts removing the directory of name; live are the holders that
// must have ended before it is deleted. It is not an error that there is no
// such directory. A name already waiting for its move is moved again, with
// the holders of both.
func (s *Set) Retire(name string, live []string) error {
	if !ValidName(name) {
		return fmt.Errorf("keyeddirs: invalid name %q", name)
	}
	if _, err := os.Lstat(s.Path(name)); errors.Is(err, fs.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	base, p, err := s.unmoved(name)
	if err != nil {
		return err
	}
	if base == "" {
		if base, err = s.freshBase(name); err != nil {
			return err
		}
	}
	p.Name = name
	for _, h := range live {
		if !slices.Contains(p.Holders, h) {
			p.Holders = append(p.Holders, h)
		}
	}
	if err := s.writeWait(base, p); err != nil {
		return err
	}
	// A failed move is not a failure of the retirement: Sweep retries it.
	_ = s.moveAside(name, base)
	return nil
}

// Sweep finishes what Retire started. A directory that is still under its
// name is moved aside (its pending retire is dropped instead when wanted says
// the name is in use again); a moved directory is deleted, with its wait file,
// once running reports none of its holders. running and wanted may be nil
// (nothing runs, nothing is wanted). It reports the first error and goes on.
func (s *Set) Sweep(running func(holder string) bool, wanted func(name string) bool) error {
	ents, err := os.ReadDir(s.root)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var first error
	note := func(err error) {
		if err != nil && first == nil {
			first = err
		}
	}
	for _, e := range ents {
		base, ok := strings.CutSuffix(e.Name(), suffix)
		if !ok || !strings.HasPrefix(base, prefix) {
			continue
		}
		p, err := s.readWait(base)
		if err != nil {
			note(err)
			continue
		}
		moved := false
		if fi, err := os.Lstat(filepath.Join(s.root, base)); err == nil {
			moved = fi.IsDir() || fi.Mode()&os.ModeSymlink != 0
		}
		if !moved {
			if !ValidName(p.Name) {
				note(os.Remove(s.waitPath(base)))
				continue
			}
			if _, err := os.Lstat(s.Path(p.Name)); errors.Is(err, fs.ErrNotExist) {
				// Nothing left to move: the intent is void.
				note(os.Remove(s.waitPath(base)))
				continue
			}
			if wanted != nil && wanted(p.Name) {
				note(os.Remove(s.waitPath(base)))
				continue
			}
			if err := s.moveAside(p.Name, base); err != nil {
				note(err)
				continue
			}
		}
		if running != nil {
			alive := false
			for _, h := range p.Holders {
				if running(h) {
					alive = true
					break
				}
			}
			if alive {
				continue
			}
		}
		// The wait file goes last: a crash in between leaves a wait file
		// with no directory, which the next Sweep drops.
		if err := os.RemoveAll(filepath.Join(s.root, base)); err != nil {
			note(err)
			continue
		}
		note(os.Remove(s.waitPath(base)))
	}
	return first
}

func (s *Set) moveAside(name, base string) error {
	return s.rename(s.Path(name), filepath.Join(s.root, base))
}

// unmoved finds the wait file of name whose directory was not moved yet.
func (s *Set) unmoved(name string) (string, pending, error) {
	ents, err := os.ReadDir(s.root)
	if err != nil {
		return "", pending{}, err
	}
	for _, e := range ents {
		base, ok := strings.CutSuffix(e.Name(), suffix)
		if !ok || !strings.HasPrefix(base, prefix) {
			continue
		}
		p, err := s.readWait(base)
		if err != nil || p.Name != name {
			continue
		}
		if _, err := os.Lstat(filepath.Join(s.root, base)); errors.Is(err, fs.ErrNotExist) {
			return base, p, nil
		}
	}
	return "", pending{}, nil
}

// freshBase is the first .deleted-<name>-<n> that has neither a directory nor
// a wait file.
func (s *Set) freshBase(name string) (string, error) {
	for n := 1; ; n++ {
		base := prefix + name + "-" + strconv.Itoa(n)
		_, errDir := os.Lstat(filepath.Join(s.root, base))
		_, errWait := os.Lstat(s.waitPath(base))
		if errors.Is(errDir, fs.ErrNotExist) && errors.Is(errWait, fs.ErrNotExist) {
			return base, nil
		}
	}
}

func (s *Set) writeWait(base string, p pending) error {
	b, err := json.Marshal(p)
	if err != nil {
		return err
	}
	return fsutil.WriteAtomic(s.waitPath(base), b, 0o600)
}

func (s *Set) readWait(base string) (pending, error) {
	b, err := fsutil.ReadSmall(s.waitPath(base), 1<<20)
	if err != nil {
		return pending{}, err
	}
	var p pending
	if err := json.Unmarshal(b, &p); err != nil {
		return pending{}, fmt.Errorf("keyeddirs: %s: %w", s.waitPath(base), err)
	}
	return p, nil
}
