package fsutil

import (
	"fmt"
	"io"
	"os"
)

// ReadSmall reads the file at path, which must be a regular file of at most
// limit bytes. It opens the path first (never following a symlink at the
// last element, and never blocking on a pipe) and then asks the open file
// what it is, so what is checked is what is read: there is no window between
// a stat and an open in which the path can be replaced. A path that does not
// exist, also one removed since the caller last looked, is an error that
// satisfies errors.Is(err, fs.ErrNotExist). Anything but a regular file is
// ErrNotRegular, and a file over limit bytes, also one that grows while it is
// read, is ErrTooLarge.
func ReadSmall(path string, limit int64) ([]byte, error) {
	raw, _, err := ReadSmallInfo(path, limit)
	return raw, err
}

// ReadSmallInfo is ReadSmall that also returns the FileInfo of the open file
// it read, for callers that key a cache on the identity of what they read.
func ReadSmallInfo(path string, limit int64) ([]byte, os.FileInfo, error) {
	return readSmall(path, limit, openNoFollow)
}

// ReadSmallFollow is ReadSmall for a path a person chose, which may be a
// symlink to the file (a mounted secret, a dotfile manager's link): the link
// is followed, and it is what the link points to that has to be a regular
// file of at most limit bytes.
func ReadSmallFollow(path string, limit int64) ([]byte, error) {
	raw, _, err := readSmall(path, limit, openNonBlock)
	return raw, err
}

// afterOpen, when a test sets it, runs between the open and the fstat, where
// a racing replacement of the path would have to land.
var afterOpen func()

func readSmall(path string, limit int64, flags int) ([]byte, os.FileInfo, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|flags, 0)
	if err != nil {
		if isSymlinkRefusal(err) {
			return nil, nil, fmt.Errorf("%s: %w", path, ErrNotRegular)
		}
		return nil, nil, err
	}
	defer f.Close()
	if afterOpen != nil {
		afterOpen()
	}
	fi, err := f.Stat()
	if err != nil {
		return nil, nil, err
	}
	if !fi.Mode().IsRegular() {
		return nil, nil, fmt.Errorf("%s: %w", path, ErrNotRegular)
	}
	if fi.Size() > limit {
		return nil, nil, fmt.Errorf("%s: %w (over %d bytes)", path, ErrTooLarge, limit)
	}
	raw, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return nil, nil, err
	}
	if int64(len(raw)) > limit {
		return nil, nil, fmt.Errorf("%s: %w (over %d bytes)", path, ErrTooLarge, limit)
	}
	return raw, fi, nil
}
