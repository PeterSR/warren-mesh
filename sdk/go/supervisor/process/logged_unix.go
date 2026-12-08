//go:build unix

package process

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"os/exec"
	"os/signal"
	"syscall"

	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
	"golang.org/x/sys/unix"
)

// ExecLogged replaces the calling process with binary (verified by its
// hash first), with args. Its output goes through a pipe to a
// `record-logs` helper of the supervisor's own executable, which writes
// timestamped lines to the caller's stdout and outlives the supervisor; the
// process identity (pid, process group) stays the caller's. A supervisor
// that launches through another manager (warren-systemd through
// systemd-run) execs its `logged-run` helper, which calls this.
func ExecLogged(binary supervisor.Binary, args []string) error {
	return execLogged(binary, args, nil)
}

// helperEnvName is the marker the record-logs helper carries. Its value is
// derived from the launch's nonce by a one-way function (helperMarker), so
// the helper never holds WARREN_LAUNCH, the token the core checks on a
// launch, and a stop can still tell the helper is the launch's.
const helperEnvName = "WARREN_LOG_HELPER"

// helperMarker is the helper's marker value for the launch of nonce.
func helperMarker(nonce string) string {
	sum := sha256.Sum256([]byte("record-logs:" + nonce))
	return hex.EncodeToString(sum[:])
}

// execLogged is ExecLogged; started, when set, is told the pid of the helper
// once it runs and before the program is exec'd.
func execLogged(binary supervisor.Binary, args []string, started func(pid int) error) error {
	if err := binary.Verify(); err != nil {
		return err
	}
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	src, dst, err := os.Pipe()
	if err != nil {
		return err
	}
	defer dst.Close()
	logger := exec.Command(exe, RecordLogsCommand)
	// The caller's environment holds the program's secret env values; the
	// helper needs none of it, and only the program may hold them. It keeps
	// its own marker (derived from the launch's nonce, not the nonce, which
	// is a credential) and the mesh name, no secrets, so a stop can tell the
	// helper is the launch's even after the program has exited and cleared
	// its own environment.
	logger.Env = []string{}
	if nonce, ok := os.LookupEnv("WARREN_LAUNCH"); ok {
		logger.Env = append(logger.Env, helperEnvName+"="+helperMarker(nonce))
	}
	if mesh, ok := os.LookupEnv("WARREN_MESH"); ok {
		logger.Env = append(logger.Env, "WARREN_MESH="+mesh)
	}
	logger.Stdin, logger.Stdout, logger.Stderr = src, os.Stdout, os.Stderr
	if err := logger.Start(); err != nil {
		src.Close()
		return err
	}
	_ = src.Close()
	pid := logger.Process.Pid
	if err := logger.Process.Release(); err != nil {
		return err
	}
	if started != nil {
		if err := started(pid); err != nil {
			return err
		}
	}
	for _, fd := range []int{1, 2} {
		if err := unix.Dup2(int(dst.Fd()), fd); err != nil {
			return err
		}
	}
	return syscall.Exec(binary.Path, append([]string{binary.Path}, args...), os.Environ())
}

func loggedRun(args []string) error {
	if len(args) < 2 {
		return errors.New("missing binary path and hash")
	}
	return ExecLogged(supervisor.Binary{Path: args[0], SHA256: args[1]}, args[2:])
}

// recordLogs is the record-logs helper. It shares the program's process
// group, session or cgroup, so a stop that signals them all (systemd's, a
// terminal's ^C) reaches it as well. It must outlive the program: a program
// that logs while it shuts down would lose those lines, and die of SIGPIPE
// on the next one before it finished stopping (docker compose then leaves
// its containers running). So it ignores the stop signals and ends when the
// last writer closes the pipe; a SIGKILL still ends it.
func recordLogs() error {
	signal.Ignore(syscall.SIGTERM, syscall.SIGINT, syscall.SIGHUP)
	return supervisor.RecordLogs(os.Stdout, os.Stdin)
}
