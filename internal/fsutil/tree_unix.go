//go:build unix

package fsutil

import (
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"golang.org/x/sys/unix"
)

const (
	// removeDepth bounds the directory fds a pass holds at once: a
	// directory this deep is renamed up to the root and handled there.
	removeDepth = 32
	// removeChunk is how many names one directory read returns.
	removeChunk = 1024
	// maxRemoveErrors is how many errors a pass keeps.
	maxRemoveErrors = 8
)

// RemoveBudget bounds one pass of RemoveTreeStep.
type RemoveBudget struct {
	Entries  int       // most entries looked at; 0 means no limit
	Deadline time.Time // stop looking at entries after this; zero means none
}

// RemoveResult says how a pass ended.
type RemoveResult struct {
	// Done: the tree is gone.
	Done bool
	// Exhausted: the pass stopped on its budget, not for lack of work.
	Exhausted bool
	// Removed counts the entries the pass deleted or moved, Looked those it
	// examined: a pass that removes few of what it looks at is not getting
	// anywhere.
	Removed, Looked int
}

// testHook is called, in tests, before an entry is examined (stage 0) and
// after it was found to be a directory but before it is opened (stage 1).
// depth is the depth of the directory the entry is in.
var testHook func(stage, depth int)

type remover struct {
	root      int
	mount     mountKey
	budget    RemoveBudget
	looked    int
	removed   int
	moved     int  // subtrees renamed up to the root
	exhausted bool // the budget ran out
	retry     bool // something was in the way and may not be later
	errs      []error
}

func (r *remover) fail(err error) {
	if err == nil || errors.Is(err, unix.ENOENT) {
		return
	}
	if len(r.errs) < maxRemoveErrors {
		r.errs = append(r.errs, err)
	}
}

// spent counts one entry and reports whether the budget is used up.
func (r *remover) spent() bool {
	if r.exhausted {
		return true
	}
	r.looked++
	if (r.budget.Entries > 0 && r.looked > r.budget.Entries) ||
		(r.looked%32 == 0 && !r.budget.Deadline.IsZero() && time.Now().After(r.budget.Deadline)) {
		r.exhausted = true
	}
	return r.exhausted
}

// RemoveTreeStep does one bounded pass at deleting path and everything below
// it, without following symlinks (every step goes through an open directory
// by name, and a name is never resolved as a path) and without descending
// into another mount. It holds a bounded number of fds however deep the tree
// is: a subtree deeper than that is renamed up to the root for a later pass.
// It keeps going past entries it cannot remove and returns what failed. The
// caller repeats while the result is not Done, with whatever pause it likes.
func RemoveTreeStep(path string, b RemoveBudget) (RemoveResult, error) {
	var st unix.Stat_t
	if err := unix.Lstat(path, &st); err != nil {
		if err == unix.ENOENT {
			return RemoveResult{Done: true}, nil
		}
		return RemoveResult{}, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFDIR {
		if err := os.Remove(path); err != nil {
			return RemoveResult{}, err
		}
		return RemoveResult{Done: true, Removed: 1, Looked: 1}, nil
	}
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return RemoveResult{}, err
	}
	defer unix.Close(fd)
	m, err := mountOf(fd)
	if err != nil {
		return RemoveResult{}, err
	}
	r := &remover{root: fd, mount: m, budget: b}
	r.emptyDir(fd, 0)
	res := RemoveResult{Exhausted: r.exhausted, Removed: r.removed, Looked: r.looked}
	if len(r.errs) > 0 {
		return res, errors.Join(r.errs...)
	}
	if r.exhausted || r.moved > 0 || r.retry {
		return res, nil
	}
	if err := os.Remove(path); err != nil {
		if errors.Is(err, unix.ENOTEMPTY) {
			return res, nil // something was added meanwhile
		}
		return res, err
	}
	res.Done = true
	return res, nil
}

// emptyDir removes the entries of the directory open as fd.
func (r *remover) emptyDir(fd, depth int) {
	dup, err := unix.Dup(fd)
	if err != nil {
		r.fail(err)
		return
	}
	dir := os.NewFile(uintptr(dup), "dir")
	defer dir.Close()
	_, _ = dir.Seek(0, 0) // the offset is shared with fd: start again
	for !r.exhausted {
		names, err := dir.Readdirnames(removeChunk)
		for _, n := range names {
			if r.spent() {
				return
			}
			r.entry(fd, n, depth)
		}
		if err != nil {
			if err != io.EOF {
				r.fail(err)
			}
			return
		}
	}
}

func (r *remover) entry(fd int, n string, depth int) {
	if testHook != nil {
		testHook(0, depth)
	}
	var cs unix.Stat_t
	if err := unix.Fstatat(fd, n, &cs, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		r.fail(err)
		return
	}
	if cs.Mode&unix.S_IFMT != unix.S_IFDIR {
		if err := unix.Unlinkat(fd, n, 0); err != nil {
			r.fail(err)
		} else {
			r.removed++
		}
		return
	}
	if depth >= removeDepth {
		// Too deep to keep a fd per level: hand the subtree to the root,
		// where the next pass starts it again from the top.
		r.moved++
		if err := unix.Renameat(fd, n, r.root, fmt.Sprintf(".deep-%d-%d", r.moved, time.Now().UnixNano())); err != nil {
			r.moved--
			r.fail(err)
		} else {
			r.removed++
		}
		return
	}
	if testHook != nil {
		testHook(1, depth)
	}
	sub, err := unix.Openat(fd, n, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		r.fail(err)
		return
	}
	defer unix.Close(sub)
	m, err := mountOf(sub)
	if err != nil {
		r.fail(err)
		return
	}
	if m != r.mount {
		r.fail(fmt.Errorf("%s is another mount", n))
		return
	}
	r.emptyDir(sub, depth+1)
	if r.exhausted {
		return
	}
	if err := unix.Unlinkat(fd, n, unix.AT_REMOVEDIR); err != nil {
		if errors.Is(err, unix.ENOTEMPTY) {
			r.retry = true // entries appeared or a handed-off subtree was in it
		} else {
			r.fail(err)
		}
	} else {
		r.removed++
	}
}
