//go:build warren_upgrade_candidate

package main

import (
	"database/sql"
	"os"
	"path/filepath"
	"slices"

	"github.com/warren-mesh/warren-mesh/internal/store"
)

const testUpgradeEnabled = true

func buildStoreOptions() store.Options {
	version := store.SchemaVersion() + 1
	migrations := append(slices.Clone(store.Migrations), store.Migration{Version: version, MinReader: version,
		Name: "synthetic upgrade migration", Up: func(tx *sql.Tx) error {
			if seed := os.Getenv("WARREN_SEED"); seed != "" {
				testFault(filepath.Dir(seed), "migration")
			}
			_, err := tx.Exec("CREATE TABLE upgrade_synthetic (value TEXT)")
			return err
		}})
	return store.Options{Migrations: migrations, Faults: &store.Faults{At: func(point string) error {
		if point == store.PointSnapshotBeforeRename {
			if seed := os.Getenv("WARREN_SEED"); seed != "" {
				testFault(filepath.Dir(seed), "snapshot")
			}
		}
		return nil
	}}}
}
