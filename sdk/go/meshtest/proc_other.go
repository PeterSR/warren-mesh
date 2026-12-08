//go:build !linux

package meshtest

import (
	"os"
	"syscall"
)

func supervisorAttr() *syscall.SysProcAttr { return nil }
func terminate(p *os.Process)              { _ = p.Kill() }
func killGroup(p *os.Process)              { _ = p.Kill() }
func killUnder(string) int                 { return 0 }
func ownedByUs(string) bool                { return false }
func startTime(int) (string, bool)         { return "", false }
func pidNamespace() string                 { return "" }
func bootID() string                       { return "" }
