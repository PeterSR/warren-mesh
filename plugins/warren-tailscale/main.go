// Command warren-tailscale is Warren's Tailscale plugin: a link and an
// admission plugin for a tailnet. It talks to Warren over the sockets in
// its component directory and to tailscaled over its local API.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/warren-mesh/warren-mesh/plugins/warren-tailscale/internal/tailscale"
	"github.com/warren-mesh/warren-mesh/plugins/warren-tailscale/internal/tslink"
	"github.com/warren-mesh/warren-mesh/sdk/go/link"
	"github.com/warren-mesh/warren-mesh/sdk/go/version"
)

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }

func run(args []string, out, errw io.Writer) int {
	fs := flag.NewFlagSet("warren-tailscale", flag.ContinueOnError)
	fs.SetOutput(errw)
	tag := fs.String("tag", "tag:warren", "tailnet tag peers must carry")
	port := fs.Int("port", 7778, "TCP port to listen and dial on")
	socket := fs.String("socket", tailscale.DefaultSocket, "tailscaled socket")
	dir := fs.String("dir", os.Getenv("WARREN_PROGRAM_DIR"), "program directory")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *dir == "" {
		fmt.Fprintln(errw, "warren-tailscale: no program directory (--dir or WARREN_PROGRAM_DIR)")
		return 2
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	// The port and the tag are mesh-wide: every member dials peers on that
	// port and requires that tag, so they come from the Link's shared section
	// when Warren serves one; --port and --tag are the fallback.
	var shared struct {
		Port int    `json:"port"`
		Tag  string `json:"tag"`
	}
	if served, err := link.ReadSectionsIfServed(ctx, filepath.Join(*dir, "link.sock"), nil, &shared); err != nil {
		fmt.Fprintln(errw, "warren-tailscale:", err)
		return 1
	} else if served {
		if shared.Port < 0 || shared.Port > 65535 {
			fmt.Fprintln(errw, "warren-tailscale: the Link's shared port must be between 1 and 65535")
			return 2
		}
		if shared.Port != 0 {
			*port = shared.Port
		}
		if shared.Tag != "" {
			*tag = shared.Tag
		}
	}
	p := tslink.New(tslink.Config{Tag: *tag, Port: *port, Socket: *socket, Dir: *dir, Version: version.Version,
		Log: slog.New(slog.NewTextHandler(errw, nil))})
	_ = p.Run(ctx)
	return 0
}
