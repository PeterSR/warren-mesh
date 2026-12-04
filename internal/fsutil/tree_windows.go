//go:build windows

package fsutil

import (
	"os"
	"time"
)

// RemoveBudget bounds one pass of RemoveTreeStep.
type RemoveBudget struct {
	Entries  int
	Deadline time.Time
}

// RemoveResult says how a pass ended.
type RemoveResult struct {
	Done, Exhausted bool
	Removed, Looked int
}

// RemoveTreeStep deletes path whole with os.RemoveAll. That is path-based,
// so a directory swapped for a link mid-walk could in principle be followed;
// it is acceptable here only because no sandbox writes the child directories
// on Windows (Go's RemoveAll does not walk into junctions, symlinks or mount
// points as directories). The budget is not used: one pass does everything.
func RemoveTreeStep(path string, _ RemoveBudget) (RemoveResult, error) {
	if err := os.RemoveAll(path); err != nil {
		return RemoveResult{}, err
	}
	return RemoveResult{Done: true}, nil
}
