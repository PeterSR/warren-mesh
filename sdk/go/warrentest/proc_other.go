//go:build !linux

package warrentest

import (
	"os"
	"syscall"
)

func supervisorAttr() *syscall.SysProcAttr { return nil }
func terminate(p *os.Process)              { _ = p.Kill() }
func killGroup(p *os.Process)              { _ = p.Kill() }
func killUnder(string)                     {}
