//go:build unix

package fsutil

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestRemoveTreeIgnoresSwappedDir(t *testing.T) {
	// The victim directory is put where a directory was after the walker saw
	// it as a directory and before it opened it: first at the top level (a),
	// then inside a directory the walker already holds open (a/b).
	for _, swapDepth := range []int{0, 1} {
		t.Run(fmt.Sprint("depth", swapDepth), func(t *testing.T) {
			base := t.TempDir()
			root, outside := filepath.Join(base, "retired"), filepath.Join(base, "victim")
			for _, d := range []string{filepath.Join(root, "a", "b"), outside} {
				if err := os.MkdirAll(d, 0o700); err != nil {
					t.Fatal(err)
				}
			}
			for i := 0; i < 300; i++ {
				for _, d := range []string{filepath.Join(root, "a", "b"), outside} {
					if err := os.WriteFile(filepath.Join(d, fmt.Sprint("f", i)), nil, 0o600); err != nil {
						t.Fatal(err)
					}
				}
			}
			target := filepath.Join(root, "a")
			if swapDepth == 1 {
				target = filepath.Join(root, "a", "b")
			}
			swapped := false
			testHook = func(stage, depth int) {
				if stage != 1 || depth != swapDepth || swapped {
					return
				}
				swapped = true
				if err := os.Rename(target, target+".gone"); err != nil {
					t.Error(err)
					return
				}
				if err := os.Symlink(outside, target); err != nil {
					t.Error(err)
				}
			}
			defer func() { testHook = nil }()
			for range 20 {
				if res, _ := RemoveTreeStep(root, RemoveBudget{}); res.Done {
					break
				}
			}
			if !swapped {
				t.Fatal("the swap never happened")
			}
			if ents, _ := os.ReadDir(outside); len(ents) != 300 {
				t.Fatalf("%d of 300 files outside the tree are left", len(ents))
			}
		})
	}
}
