//go:build !warren_upgrade_test && !warren_upgrade_candidate

package main

import "github.com/warren-mesh/warren-mesh/internal/store"

const testUpgradeEnabled = false

func buildStoreOptions() store.Options { return store.Options{} }

func testFault(string, string) {}
