//go:build unix

package process

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/internal/procobs"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
)

// Observe judges the process pid as the process of launch l, for a backend
// whose process manager reports pid as the launch's current process
// (warren-systemd: a unit's main pid). It is the observation the exec
// backend's Inspect makes, with the same rules:
//
//   - Exited is decided by a process handle opened before any read (a pidfd
//     on Linux), never by a read that failed: a process that has exited
//     after a read is exited, whatever the read returned (a truncated
//     environment, a missing executable, a denied read).
//   - Every other read only counts if the process is alive after it. The
//     process must run l's binary (or the supervisor's own executable, as a
//     launch helper does before its exec). Its environment is not read: the
//     manager's pid is the launch's own process, and the pid, with the
//     handle opened right after the manager named it, is the identity.
//     Reads that fail or disagree while it lives (an exec in progress) are
//     retried for two seconds, then reported: denied as an error wrapping
//     ErrUnverifiable, another image as ErrImageMismatch, one that stays
//     unreadable as a plain error the caller retries later.
//   - Once the process has exited, exit gives its status from whoever reaped
//     it; it may wait for that to be recorded, and an error from it is
//     Observe's error. A nil status means unknown.
//
// The returned Process has no Since: the caller knows when its manager
// started the process.
func Observe(ctx context.Context, l supervisor.Launch, pid int, exit func(context.Context) (*supervisor.Exit, error)) (supervisor.Process, error) {
	// No Env: the manager names pid as the launch's own process, and a
	// program may rewrite its environment memory (postgres, nginx), so its
	// environment would prove nothing and fail on every pass.
	spec := procobs.Spec{PID: pid, Image: acceptImage(l.Binary.SHA256)}
	if exit != nil {
		spec.Exit = func(ctx context.Context) (*procobs.Exit, error) {
			e, err := exit(ctx)
			if e == nil || err != nil {
				return nil, err
			}
			return &procobs.Exit{Code: e.Code, Signal: e.Signal, At: e.At}, nil
		}
	}
	obs, err := procobs.Observe(ctx, spec)
	return toProcess(obs, err, time.Time{})
}

// launchEnv is what a launch's process environment holds that names it.
func launchEnv(l supervisor.Launch) []string {
	return []string{"WARREN_LAUNCH=" + l.Nonce, "WARREN_MESH=" + l.Mesh}
}

// helperEnv is what the launch's record-logs helper's environment holds that
// names it: a marker derived from the nonce (see helperMarker), not the nonce.
func helperEnv(l supervisor.Launch) []string {
	return []string{helperEnvName + "=" + helperMarker(l.Nonce), "WARREN_MESH=" + l.Mesh}
}

// acceptImage accepts the launch binary's hash, and the supervisor's own
// executable: the launch helper's image before it execs the program, and
// after an exec that failed, until it exits.
func acceptImage(want string) func(string) bool {
	return func(sum string) bool {
		if sum == want {
			return true
		}
		self, err := os.Executable()
		if err != nil {
			return false
		}
		ours, err := fsutil.SHA256FileCached(self)
		return err == nil && ours == sum
	}
}

// toProcess maps an observation onto the Backend contract: Launching and
// Running are running, Mismatch and Unverifiable are the sentinel errors
// with the pid for Stop, Exited carries its status (nil when unknown).
func toProcess(obs procobs.Observation, err error, since time.Time) (supervisor.Process, error) {
	if errors.Is(err, procobs.ErrForeign) {
		return supervisor.Process{}, fmt.Errorf("launch or mesh mismatch: %w", err)
	}
	if err != nil {
		return supervisor.Process{}, err
	}
	switch obs.State {
	case procobs.Launching, procobs.Running:
		return supervisor.Process{PID: obs.PID, Since: since, Running: true}, nil
	case procobs.Mismatch:
		return supervisor.Process{PID: obs.PID, Since: since}, fmt.Errorf("pid %d %w: %w", obs.PID, supervisor.ErrImageMismatch, obs.Err)
	case procobs.Unverifiable:
		return supervisor.Process{PID: obs.PID, Since: since}, fmt.Errorf("pid %d %w: %w", obs.PID, supervisor.ErrUnverifiable, obs.Err)
	case procobs.Exited:
		var exit *supervisor.Exit
		if e := obs.Exit; e != nil {
			exit = &supervisor.Exit{Code: e.Code, Signal: e.Signal, At: e.At}
		}
		return supervisor.Process{Exit: exit}, nil
	}
	return supervisor.Process{}, fmt.Errorf("unknown observation %v", obs.State)
}
