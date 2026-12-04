//go:build warren_upgrade_test || warren_upgrade_candidate

package main

import (
	"os"
	"path/filepath"
	"strings"
	"time"
)

func testFault(state, point string) {
	raw, err := os.ReadFile(filepath.Join(state, ".fault-"+point))
	if err != nil {
		return
	}
	if err := os.Remove(filepath.Join(state, ".fault-"+point)); err != nil {
		return
	}
	if strings.TrimSpace(string(raw)) == "hang" {
		for {
			time.Sleep(time.Hour)
		}
	}
	os.Exit(87)
}
