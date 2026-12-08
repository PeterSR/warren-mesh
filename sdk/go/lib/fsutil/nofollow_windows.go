//go:build windows

package fsutil

// openNoFollow is nothing on Windows: Go opens a reparse point as the file
// it names, and the fstat of the open file still decides what it is.
const (
	openNoFollow = 0
	openNonBlock = 0
)

func isSymlinkRefusal(error) bool { return false }
