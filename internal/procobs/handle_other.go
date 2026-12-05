//go:build unix && !linux && !darwin

package procobs

import "syscall"

// Handle is unavailable on this platform: Open returns ErrUnsupported.
type Handle struct{ pid int }

// Open is unsupported on this platform.
func Open(int, string) (*Handle, error) { return nil, ErrUnsupported }

// Identity is unsupported on this platform.
func Identity(int) (string, error) { return "", ErrUnsupported }

// BootID is unsupported on this platform.
func BootID() (string, error) { return "", ErrUnsupported }

// GroupMembers is unsupported on this platform.
func GroupMembers(int) ([]int, error) { return nil, ErrUnsupported }

func (h *Handle) PID() int                    { return h.pid }
func (h *Handle) Start() string               { return "" }
func (h *Handle) Exited() bool                { return true }
func (h *Handle) Signal(syscall.Signal) error { return ErrUnsupported }
func (h *Handle) Close() error                { return nil }
func (h *Handle) environ() ([]byte, error)    { return nil, ErrUnsupported }
func (h *Handle) imageSum() (string, error)   { return "", ErrUnsupported }

// Member is one process of a tree: its pid and start identity.
type Member struct {
	PID   int
	Start string
}

// Descendants is unsupported on this platform.
func Descendants(int) ([]Member, error) { return nil, ErrUnsupported }
