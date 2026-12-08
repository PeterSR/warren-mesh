//go:build unix

package procobs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"syscall"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
)

// Observe answers once what the process s describes is, by the rules in the
// package documentation. It returns an error only when the process is proven
// alive and still could not be judged (it stayed unreadable or foreign for
// the settle window, or a read failed for another reason), when the Spec's
// Exit function fails, or when ctx ends. A lifecycle transition is never an
// error.
func Observe(ctx context.Context, s Spec) (Observation, error) {
	if s.PID <= 1 {
		return Observation{}, fmt.Errorf("invalid pid %d", s.PID)
	}
	if s.Boot != "" {
		if boot, err := BootID(); err == nil && boot != s.Boot {
			return exited(ctx, s)
		}
	}
	h, err := Open(s.PID, s.Start)
	if errors.Is(err, ErrGone) {
		return exited(ctx, s)
	}
	if err != nil {
		return Observation{}, err
	}
	defer h.Close()
	if s.LaunchLock != "" {
		held, err := lockHeld(s.LaunchLock)
		if err != nil {
			return Observation{}, err
		}
		if held {
			if h.Exited() {
				return exited(ctx, s)
			}
			return Observation{State: Launching, PID: s.PID}, nil
		}
	}
	deadline := time.Now().Add(settle)
	// A foreign environment is retried only while there is evidence of an
	// exec in flight: the image changed between two reads. A process that
	// rewrote its environment memory (setproctitle) stays foreign with an
	// unchanged image, and is decided on the second read, not after the
	// settle window.
	var foreignSum string
	foreignSeen := false
	for {
		v, err := h.judge(s)
		// The rule: a read counts only if the process is alive after it.
		if h.Exited() {
			return exited(ctx, s)
		}
		switch v {
		case judgedRunning:
			return Observation{State: Running, PID: s.PID}, nil
		case judgedMismatch:
			return Observation{State: Mismatch, PID: s.PID, Err: err}, nil
		case judgedError:
			return Observation{}, fmt.Errorf("pid %d: %w", s.PID, err)
		}
		if v == judgedForeign {
			sum, serr := h.imageSum()
			if h.Exited() {
				return exited(ctx, s)
			}
			if serr == nil && foreignSeen && sum == foreignSum {
				return Observation{}, fmt.Errorf("pid %d: %w", s.PID, ErrForeign)
			}
			foreignSeen, foreignSum = serr == nil, sum
		} else {
			foreignSeen = false
		}
		if !time.Now().Before(deadline) {
			switch v {
			case judgedDenied:
				return Observation{State: Unverifiable, PID: s.PID, Err: err}, nil
			case judgedForeign:
				return Observation{}, fmt.Errorf("pid %d: %w", s.PID, ErrForeign)
			default:
				return Observation{}, fmt.Errorf("pid %d: %w: %w", s.PID, ErrUnsettled, err)
			}
		}
		select {
		case <-ctx.Done():
			return Observation{}, ctx.Err()
		case <-time.After(2 * time.Millisecond):
		}
	}
}

func exited(ctx context.Context, s Spec) (Observation, error) {
	obs := Observation{State: Exited}
	if s.Exit != nil {
		exit, err := s.Exit(ctx)
		if err != nil {
			return Observation{}, err
		}
		obs.Exit = exit
	}
	return obs, nil
}

// judged is what one round of reads found, before the liveness check that
// decides whether it counts.
type judged int

const (
	judgedRunning    judged = iota
	judgedMismatch          // final
	judgedError             // final
	judgedDenied            // retried, then Unverifiable
	judgedUnreadable        // retried, then ErrUnsettled
	judgedForeign           // retried, then ErrForeign
)

func (h *Handle) judge(s Spec) (judged, error) {
	if s.Env != nil {
		raw, err := h.environ()
		if v, failed := readFailure(err); failed {
			return v, err
		}
		if len(raw) == 0 {
			// The environment of a process inside an exec reads empty.
			return judgedUnreadable, errors.New("empty environment")
		}
		if !holds(raw, s.Env) {
			return judgedForeign, ErrForeign
		}
	}
	if s.Image != nil {
		sum, err := h.imageSum()
		if v, failed := readFailure(err); failed {
			return v, err
		}
		if !s.Image(sum) {
			return judgedMismatch, fmt.Errorf("image sha256 %s", sum)
		}
	}
	return judgedRunning, nil
}

func readFailure(err error) (judged, bool) {
	switch {
	case err == nil:
		return 0, false
	case errors.Is(err, os.ErrPermission):
		return judgedDenied, true
	case errors.Is(err, os.ErrNotExist), errors.Is(err, syscall.ESRCH), errors.Is(err, ErrGone):
		return judgedUnreadable, true
	}
	return judgedError, true
}

// holds reports whether the NUL-separated environment raw holds every
// entry. Only complete entries count: a read cut short ends without its NUL,
// and its last entry is not taken for a whole one.
func holds(raw []byte, entries []string) bool {
	padded := append([]byte{0}, raw...)
	for _, e := range entries {
		if !bytes.Contains(padded, []byte("\x00"+e+"\x00")) {
			return false
		}
	}
	return true
}

// HasEnv reports whether the process's environment holds every entry. It
// reads the whole environment, then checks the process is still alive: one
// that exited meanwhile is ErrGone, whatever the read returned.
func (h *Handle) HasEnv(entries []string) (bool, error) {
	raw, err := h.environ()
	if h.Exited() {
		return false, ErrGone
	}
	if err != nil {
		return false, err
	}
	return holds(raw, entries), nil
}

// lockHeld reports whether another open file description holds the flock
// on path. A missing file is not held.
func lockHeld(path string) (bool, error) {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer f.Close()
	err = fsutil.TryLock(f)
	if errors.Is(err, fsutil.ErrLocked) {
		return true, nil
	}
	return false, err
}
