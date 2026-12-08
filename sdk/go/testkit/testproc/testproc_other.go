//go:build !linux

package testproc

import "os/exec"

func attach(*exec.Cmd) {}

func selfIdentity() string { return "" }

func watch(string) func() { return func() {} }

// alive reports every owner as alive where processes cannot be inspected,
// so Sweep removes nothing.
func alive(string) bool { return true }

// KillUnder does nothing where /proc is not available.
func KillUnder(string) {}
