//go:build warren_upgrade_test && !warren_upgrade_candidate

package main

import "github.com/warren-mesh/warren-mesh/internal/store"

const testUpgradeEnabled = true

func buildStoreOptions() store.Options { return store.Options{} }
