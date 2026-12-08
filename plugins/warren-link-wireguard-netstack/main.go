// Command warren-link-wireguard-netstack is the WireGuard link plugin: Warren's
// channels over WireGuard (wireguard-go) in a private in-process network
// stack (gVisor netstack). It opens one UDP port on the host and nothing else,
// has no network interface and needs no root. See docs/link-api.md.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/warren-mesh/warren-mesh/plugins/warren-link-wireguard-netstack/internal/wgrun"
	"github.com/warren-mesh/warren-mesh/sdk/go/version"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

// run parses the flags and runs the plugin; it returns the exit code.
func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("warren-link-wireguard-netstack", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dir := fs.String("dir", os.Getenv("WARREN_PROGRAM_DIR"), "program directory (link.sock and store.sock)")
	showVersion := fs.Bool("version", false, "print the version and exit")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *showVersion {
		fmt.Fprintln(stdout, version.Version)
		return 0
	}
	if *dir == "" {
		fmt.Fprintln(stderr, "warren-link-wireguard-netstack: no program directory (set WARREN_PROGRAM_DIR or -dir)")
		return 2
	}
	log := slog.New(slog.NewTextHandler(stderr, nil))
	return wgrun.Run(ctx, wgrun.Deps{Dir: *dir, Log: log})
}
