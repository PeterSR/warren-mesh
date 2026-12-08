// Command warren-link-tcp is a plain TCP link component: it listens on an
// address and reports a fixed list of peers. It proves nothing about who is
// at an address; Warren checks node keys itself. For LANs and tests.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"github.com/warren-mesh/warren-mesh/sdk/go/link"
	"github.com/warren-mesh/warren-mesh/sdk/go/link/tcplink"
)

type multi []string

func (m *multi) String() string     { return strings.Join(*m, ",") }
func (m *multi) Set(v string) error { *m = append(*m, v); return nil }

func main() {
	// One context for the whole run, so SIGINT and SIGTERM end the waits for
	// the Link's sections and for a busy port as well as the link itself.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Stderr)
	stop()
	os.Exit(code)
}

// run is the plugin; a stop (ctx ending) at any point is exit 0.
func run(ctx context.Context, args []string, stderr io.Writer) int {
	fs := flag.NewFlagSet("warren-link-tcp", flag.ContinueOnError)
	fs.SetOutput(stderr)
	listen := fs.String("listen", ":7779", "address to listen on")
	advertise := fs.String("advertise", "", "reachable address for invitations (default: listener, or host name on a wildcard listener)")
	name := fs.String("name", "", "this machine's name (default: host name)")
	dir := fs.String("dir", os.Getenv("WARREN_PROGRAM_DIR"), "program directory")
	var peers multi
	fs.Var(&peers, "peer", "name=host:port of a peer (repeatable)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	fail := func(code int, format string, a ...any) int {
		if ctx.Err() != nil {
			return 0
		}
		fmt.Fprintf(stderr, "warren-link-tcp: "+format+"\n", a...)
		return code
	}
	// The Link's shared section holds the port every node of the mesh uses;
	// the flags are what a plugin run by hand falls back to.
	var shared struct {
		Port int `json:"port"`
	}
	served, err := link.ReadSectionsIfServed(ctx, filepath.Join(*dir, "link.sock"), nil, &shared)
	if err != nil {
		return fail(1, "%v", err)
	}
	if served && shared.Port != 0 {
		if shared.Port < 0 || shared.Port > 65535 {
			return fail(2, "the Link's shared port must be between 1 and 65535")
		}
		host, _, err := net.SplitHostPort(*listen)
		if err != nil {
			return fail(2, "--listen: %v", err)
		}
		*listen = net.JoinHostPort(host, strconv.Itoa(shared.Port))
	}
	if *name == "" {
		h, _ := os.Hostname()
		*name, _, _ = strings.Cut(h, ".")
	}
	l, err := tcplink.Listen(ctx, filepath.Join(*dir, "link.sock"), *name, *listen)
	if err != nil {
		return fail(1, "%v", err)
	}
	var rs []link.Route
	for _, p := range peers {
		n, a, ok := strings.Cut(p, "=")
		if !ok {
			return fail(2, "--peer wants name=host:port")
		}
		rs = append(rs, link.Route{Name: n, Address: a})
	}
	host, port, _ := net.SplitHostPort(l.Address())
	switch {
	case *advertise == "":
		if ip := net.ParseIP(host); ip != nil && ip.IsUnspecified() {
			host, _ = os.Hostname()
		}
		*advertise = net.JoinHostPort(host, port)
	default:
		// A host alone takes the listen port; a host:port must agree with it,
		// so the address in invites is the one the link listens on.
		if h, p, err := net.SplitHostPort(*advertise); err != nil {
			*advertise = net.JoinHostPort(strings.Trim(*advertise, "[]"), port)
		} else if p != port {
			return fail(2, "--advertise %s:%s disagrees with the listening port %s; give a host only", h, p, port)
		}
	}
	l.Client.Update(link.Self{Name: *name, Address: *advertise}, rs)
	_ = l.Run(ctx)
	return 0
}
