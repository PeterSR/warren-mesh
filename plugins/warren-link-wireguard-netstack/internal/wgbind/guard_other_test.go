//go:build !linux

package wgbind

import "testing"

// requireHookKeepsData is a no-op off Linux: there is no hook.
func requireHookKeepsData(t *testing.T) {}
