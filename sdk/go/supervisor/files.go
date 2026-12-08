package supervisor

// The functions in this file are public SDK API and stable from v0.1.0: they
// are the file primitives a supervisor program needs and a plugin cannot
// import from the core (plugins use only the SDK). Warren's own plugins
// (warren-exec, warren-systemd, sdk/go/supervisor/userunit) use them.

import (
	"os"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/platform"
)

// DefaultStateBase is the directory under which Warren keeps each mesh's
// state directory (`<base>/<mesh>`) on this platform for this user. A
// Commands with an empty StateBase uses it.
func DefaultStateBase() (string, error) {
	dirs, err := platform.DefaultDirs()
	return dirs.State, err
}

// HashFile is the hex sha256 of a file's contents, the form Binary.SHA256
// takes.
func HashFile(path string) (string, error) { return fsutil.SHA256File(path) }

// HashExecutable is HashFile for a file hashed again and again, such as a
// running process's executable (/proc/<pid>/exe) that a Backend's Inspect
// checks on every pass. The sum is cached by the file's device, inode,
// size and modification and change times, so a file that is rewritten or
// replaced is read again. A file that changed in the last 2 seconds is
// never cached.
func HashExecutable(path string) (string, error) { return fsutil.SHA256FileCached(path) }

// WriteFileAtomic replaces path with data: a temporary file made
// exclusively in the same directory, synced, given perm, renamed over path,
// and then the directory synced. A failed write leaves nothing behind.
func WriteFileAtomic(path string, data []byte, perm os.FileMode) error {
	return fsutil.WriteAtomic(path, data, perm)
}

// CheckPrivateDir refuses a directory that is not private to this user: a
// symbolic link or anything but a directory, or, where the platform reports
// them, one owned by another user or accessible to group or others.
// Supervisors use it on directories that hold sockets, seeds and secrets.
func CheckPrivateDir(dir string) error { return fsutil.CheckPrivateDir(dir) }

// SyncDir makes a directory's entries durable (a no-op where the platform
// cannot sync directories), after a file in it was created, renamed or
// removed.
func SyncDir(dir string) error { return fsutil.SyncDir(dir) }
