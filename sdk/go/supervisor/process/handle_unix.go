//go:build unix

package process

import "github.com/warren-mesh/warren-mesh/sdk/go/internal/procobs"

// Handle refers to one process for as long as it is open (a pidfd on
// Linux), never to another process that took its pid. A backend whose
// manager named a process can keep one to know, without asking the manager
// again, that the process it named is still the same one.
type Handle struct{ h *procobs.Handle }

// OpenHandle opens a handle on the process that holds pid now.
func OpenHandle(pid int) (*Handle, error) {
	h, err := procobs.Open(pid, "")
	if err != nil {
		return nil, err
	}
	return &Handle{h: h}, nil
}

// PID is the process's pid.
func (h *Handle) PID() int { return h.h.PID() }

// Exited reports whether the process has exited (or been reaped).
func (h *Handle) Exited() bool { return h.h.Exited() }

// Close releases the handle.
func (h *Handle) Close() error { return h.h.Close() }
