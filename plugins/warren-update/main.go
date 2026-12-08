// Command warren-update is the update plugin: it fetches the
// artifacts this node's Distributions and Programs need, by sha256 from the
// other members' update plugins (`warren-update/2`) and then from https
// URLs under the local fetch policy, hands them to Warren through the store
// API, and serves this node's artifacts to the other members. Warren decides
// what is eligible and verifies every byte.
//
// It runs as a Program with a Service and a StoreAccess role; the template
// beside the binary (warren-update.warren.yaml) holds them, for `warren node add`.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/warren-mesh/warren-mesh/plugins/warren-update/internal/updater"
	"github.com/warren-mesh/warren-mesh/sdk/go/fetch"
	"github.com/warren-mesh/warren-mesh/sdk/go/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/version"
)

type multi []string

func (m *multi) String() string     { return strings.Join(*m, ",") }
func (m *multi) Set(v string) error { *m = append(*m, v); return nil }

func usage() {
	fmt.Fprint(os.Stderr, `usage: warren-update serve [--no-urls] [--allow-host host ...] [--max-redirects n]
                           [--max-bytes n] [--interval 30s]
       warren-update version
`)
	os.Exit(2)
}

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	switch os.Args[1] {
	case "version":
		fmt.Println(version.Version)
		return
	case "serve":
	default:
		usage()
	}
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	var hosts multi
	noURLs := fs.Bool("no-urls", false, "never fetch from URLs, only from peers")
	fs.Var(&hosts, "allow-host", "fetch URLs only from this host (repeatable; .example.org allows subdomains)")
	redirects := fs.Int("max-redirects", 5, "redirects to follow (all must stay https)")
	maxBytes := fs.Int64("max-bytes", store.MaxArtifactSize, "largest artifact to fetch")
	interval := fs.Duration("interval", 30*time.Second, "longest time between two passes")
	debug := fs.Bool("debug", false, "debug logging")
	_ = fs.Parse(os.Args[2:])
	level := slog.LevelInfo
	if *debug {
		level = slog.LevelDebug
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	if *redirects == 0 {
		*redirects = -1
	}
	p, err := updater.New(updater.Config{
		ProgramDir: os.Getenv("WARREN_PROGRAM_DIR"),
		Policy:     fetch.Policy{Disabled: *noURLs, Hosts: hosts, MaxRedirects: *redirects, MaxBytes: *maxBytes},
		Interval:   *interval,
		Log:        log,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "warren-update:", err)
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := p.Run(ctx); err != nil && ctx.Err() == nil {
		fmt.Fprintln(os.Stderr, "warren-update:", err)
		os.Exit(1)
	}
}
