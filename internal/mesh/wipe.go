package mesh

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
)

// Wipe closes the node and removes its key, database, journal and snapshots.
// It is the last step of leaving: the caller checked that a peer acknowledged
// the Leave (or that the key is known to have left).
func (n *Node) Wipe() error {
	if err := n.Close(); err != nil {
		return err
	}
	return WipeState(n.cfg.StateDir)
}

// WipeState removes a mesh's key, store and program state from its state directory.
func WipeState(dir string) error {
	ents, err := os.ReadDir(dir)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	for _, e := range ents {
		name := e.Name()
		if name == "node.key" || name == "journal.log" || name == "snapshots" || name == "store.lock" ||
			name == "install.json" || name == "burrow" || name == "programs" ||
			strings.HasPrefix(name, "warren.db") || strings.HasPrefix(name, "journal.log.") {
			if err := os.RemoveAll(filepath.Join(dir, name)); err != nil {
				return err
			}
		}
	}
	return nil
}
