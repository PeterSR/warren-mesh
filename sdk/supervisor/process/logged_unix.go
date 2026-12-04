//go:build unix

package process

import (
	"errors"
	"os"
	"os/exec"
	"syscall"

	"github.com/warren-mesh/warren-mesh/sdk/supervisor"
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
	// helper needs none of it, and only the program may hold them.
	logger.Env = []string{}
	logger.Stdin, logger.Stdout, logger.Stderr = src, os.Stdout, os.Stderr
	if err := logger.Start(); err != nil {
		src.Close()
		return err
	}
	_ = src.Close()
	if err := logger.Process.Release(); err != nil {
		return err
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
