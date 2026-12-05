//go:build unix

package process

import (
	"errors"
	"os"
	"os/exec"
	"os/signal"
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
	// helper needs none of it, and only the program may hold them. It keeps
	// the two launch markers (a nonce and a mesh name, no secrets), so a
	// stop can tell the helper is the launch's even after the program has
	// exited and cleared its own environment.
	logger.Env = []string{}
	for _, name := range []string{"WARREN_LAUNCH", "WARREN_MESH"} {
		if value, ok := os.LookupEnv(name); ok {
			logger.Env = append(logger.Env, name+"="+value)
		}
	}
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
