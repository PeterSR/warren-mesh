// Command warren-link-ssh provides routes over OpenSSH and optional bootstrap.
package main

import (
	"context"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"

	"github.com/warren-mesh/warren-mesh/plugins/warren-link-ssh/internal/sshlink"
	"github.com/warren-mesh/warren-mesh/sdk/go/link"
	"github.com/warren-mesh/warren-mesh/sdk/go/link/bootstrap"
)

type config struct {
	sshlink.Config
	Self   link.Self    `json:"self"`
	Routes []link.Route `json:"routes"`
	Listen bool         `json:"listen"`
}

func main() {
	dir := flag.String("dir", os.Getenv("WARREN_PROGRAM_DIR"), "program directory")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *dir); err != nil && ctx.Err() == nil {
		fmt.Fprintln(os.Stderr, "warren-link-ssh:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, dir string) error {
	socket := filepath.Join(dir, "link.sock")
	cfg, err := loadConfig(ctx, socket)
	if err != nil {
		return err
	}
	c := &link.Client{Socket: socket, Self: cfg.Self, Net: cfg.Config, Capabilities: []string{bootstrap.Capability},
		Bootstrap: bootstrap.Handler(cfg.Config)}
	c.SetRoutes(cfg.Routes)
	if cfg.Listen {
		port := cfg.WarrenPort
		if port == 0 {
			port = 7780
		}
		ln, err := link.ListenRetry(ctx, net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
		if err != nil {
			return err
		}
		defer ln.Close()
		go func() {
			for {
				conn, err := ln.Accept()
				if err != nil {
					return
				}
				go c.Incoming(ctx, conn, conn.RemoteAddr().String(), nil)
			}
		}()
	}
	return c.Run(ctx)
}

// loadConfig reads this Link's sections from the daemon. warrenPort is
// mesh-wide (every node's sshd forwards to it), so it is read from the shared
// section only; the rest is this node's own config.
func loadConfig(ctx context.Context, socket string) (config, error) {
	var cfg config
	var shared struct {
		WarrenPort int `json:"warrenPort"`
	}
	if err := link.ReadSections(ctx, socket, &cfg, &shared); err != nil {
		return config{}, err
	}
	cfg.WarrenPort = shared.WarrenPort
	return cfg, cfg.Validate()
}
