// Command warren-exec is the Warren supervisor that runs Programs as plain
// processes (sdk/go/supervisor/process: process groups on unix, Job Objects on
// Windows). Its boot entry is a systemd user unit on Linux, a launchd
// agent on macOS, and on Windows it prints the Scheduled Task command to
// register.
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor/process"
	"github.com/warren-mesh/warren-mesh/sdk/go/version"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "warren-exec:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if ok, err := process.RunHelper(args); ok {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	cmd := supervisor.Commands{Name: "exec", Version: version.Version, BackendName: "exec",
		Backend: process.New, Boot: boot{}}
	return cmd.RunCommand(ctx, args)
}
