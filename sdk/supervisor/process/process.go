// Package process is a supervisor Backend (sdk/supervisor) that runs each
// launch as a plain child process: in its own process group on unix, with
// a pid record and its identity (start time, executable) kept under the
// mesh's state directory so a restarted supervisor can adopt or stop it,
// and in a Job Object on Windows. Output is timestamped into the launch's
// log file. warren-exec is this backend plus a boot entry; another
// supervisor can reuse it with its own Boot.
//
// The backend starts helpers through the supervisor's own executable, so a
// supervisor using it calls RunHelper first thing in main:
//
//	if ok, err := process.RunHelper(os.Args[1:]); ok {
//		// report err and exit
//	}
package process

import (
	"os"
	"sync/atomic"

	"github.com/warren-mesh/warren-mesh/sdk/supervisor"
)

// The helper commands the backend runs through the supervisor's own
// executable.
const (
	// LaunchCommand records a launch's identity, then execs the program
	// with logging (unix).
	LaunchCommand = "launch-process"
	// RecordLogsCommand copies stdin to stdout as timestamped log lines.
	RecordLogsCommand = "record-logs"
	// LoggedRunCommand execs `<path> <sha256> [args...]` with logging
	// (unix), for supervisors that launch through another manager.
	LoggedRunCommand = "logged-run"
)

var starts atomic.Uint64

// Starts is how many launches this process's backends have attempted to start
// (Backend.Start calls that got as far as launching, successful or not). It
// is a counter for tests that check an idle supervisor starts no process: a
// steady state should leave it unchanged.
func Starts() uint64 { return starts.Load() }

// RunHelper runs the helper command args name and reports whether it was
// one. A false result means args are the supervisor's own command line.
func RunHelper(args []string) (bool, error) {
	if len(args) == 0 {
		return false, nil
	}
	switch args[0] {
	case LaunchCommand:
		return true, launchProcess(args[1:])
	case RecordLogsCommand:
		return true, supervisor.RecordLogs(os.Stdout, os.Stdin)
	case LoggedRunCommand:
		return true, loggedRun(args[1:])
	}
	return false, nil
}
