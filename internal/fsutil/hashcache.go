package fsutil

import (
	"fmt"
	"os"
	"sync"
	"time"
)

// fileKey identifies a file's contents without reading them: its device and
// inode, size, and modification and change times. Any write to the file
// changes its change time, so a file with the same key has the same bytes.
type fileKey struct {
	dev, ino     uint64
	size         int64
	mtime, ctime int64
}

var hashCache struct {
	sync.Mutex
	sums map[fileKey]string
}

// hashCacheSize bounds the cache: it is cleared when full.
const hashCacheSize = 256

// settled is how long ago a file must have last changed for its sum to be
// kept. File times come from a coarse clock, so two writes close together
// can leave the same times; a file that changed this recently is read
// every time (as git does with racily clean files). A variable for tests.
var settled = 2 * time.Second

// SHA256FileCached is SHA256File for a file that is read again and again,
// such as a running process's executable (/proc/<pid>/exe) inspected on
// every supervision pass. The sum is kept by the file's key (see fileKey),
// taken from the open file before and after it is read, so a file that
// changed or was replaced is read again, and kept only for a file that last
// changed at least settled ago. Where the platform has no such key, it is
// SHA256File.
func SHA256FileCached(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	before, ok := openFileKey(f)
	if !ok {
		return SHA256Reader(f)
	}
	hashCache.Lock()
	sum, hit := hashCache.sums[before]
	hashCache.Unlock()
	if hit {
		return sum, nil
	}
	sum, err = SHA256Reader(f)
	if err != nil {
		return "", err
	}
	if after, ok := openFileKey(f); ok && after == before && time.Since(time.Unix(0, before.ctime)) >= settled {
		hashCache.Lock()
		if hashCache.sums == nil || len(hashCache.sums) >= hashCacheSize {
			hashCache.sums = map[fileKey]string{}
		}
		hashCache.sums[before] = sum
		hashCache.Unlock()
	}
	return sum, nil
}

func openFileKey(f *os.File) (fileKey, bool) {
	fi, err := f.Stat()
	if err != nil || !fi.Mode().IsRegular() {
		return fileKey{}, false
	}
	return statKey(fi)
}

// Stamp is a short string that changes when the file fi describes is written
// or replaced: where the platform has them, its device and inode, size, and
// modification and change times, else its size and modification time.
func Stamp(fi os.FileInfo) string {
	if k, ok := statKey(fi); ok {
		return fmt.Sprintf("%d.%d.%d.%d.%d", k.dev, k.ino, k.size, k.mtime, k.ctime)
	}
	return fmt.Sprintf("%d.%d", fi.ModTime().UnixNano(), fi.Size())
}
