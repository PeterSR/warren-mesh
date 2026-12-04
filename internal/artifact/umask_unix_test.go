//go:build unix

package artifact

import "syscall"

func privateUmask() { syscall.Umask(0o077) }
