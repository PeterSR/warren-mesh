package sshlink

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

func TestDialChecksHostAndWaitsForForwarding(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("uses a shell fixture")
	}
	dir := t.TempDir()
	trace := filepath.Join(dir, "invocations")
	t.Setenv("SSH_TEST_TRACE", trace)
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	fake := `#!/bin/sh
set -eu
printf '%s\n' "$@" >> "$SSH_TEST_TRACE"
case "$*" in *guest@unknown.invalid) exit 255;; esac
printf '%s\n' 'debug2: channel 0: open confirm rwindow 1000 rmax 32' >&2
exec cat
`
	if err := os.WriteFile(filepath.Join(dir, "ssh"), []byte(fake), 0700); err != nil {
		t.Fatal(err)
	}
	c := Config{Port: 22002, WarrenPort: 7789, KnownHosts: filepath.Join(dir, "throwaway known_hosts"), IdentityFile: filepath.Join(dir, "throwaway_key")}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for _, target := range []string{"-oProxyCommand=echo@bad", "guest@unknown.invalid", "guest@host;touch bad"} {
		if conn, err := c.Dial(ctx, target); err == nil {
			_ = conn.Close()
			t.Errorf("dial accepted %q", target)
		}
	}
	conn, err := c.Dial(ctx, "guest@server.invalid")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	// The SSH process belongs to the connection after CONNECT.
	cancel()
	if err := conn.SetDeadline(time.Now().Add(testwait.Timeout())); err != nil { // testwait:ok safety-net connection deadline, scaled
		t.Fatal(err)
	}
	if _, err := io.WriteString(conn, "echo"); err != nil {
		t.Fatal(err)
	}
	if err := conn.(interface{ CloseWrite() error }).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(conn)
	if err != nil || string(got) != "echo" {
		t.Fatalf("forwarded data: %q, %v", got, err)
	}
	argv, err := os.ReadFile(trace)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"-F\nnone", "BatchMode=yes", "StrictHostKeyChecking=yes", "UpdateHostKeys=no",
		"GlobalKnownHostsFile=none", "ForwardAgent=no", "Port=22002", "-W\n127.0.0.1:7789",
		c.KnownHosts, c.IdentityFile} {
		if !strings.Contains(string(argv), want) {
			t.Errorf("missing SSH option %q", want)
		}
	}
	if strings.Contains(string(argv), "ProxyCommand") || strings.Contains(string(argv), "touch bad") {
		t.Fatal("invalid target reached ssh")
	}
}

func TestWindowsProcessArgumentQuoting(t *testing.T) {
	got := windowsArgs([]string{"", "one two", `a"b`, `C:\A B\`, `a\"b`})
	want := `"" "one two" "a\"b" "C:\A B\\" "a\\\"b"`
	if got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestPSQuoteDoublesSingleQuotes(t *testing.T) {
	for _, q := range []string{"'", "‘", "’", "‚", "‛"} {
		in := "a" + q + "; calc; " + q + "b"
		want := "'a" + q + q + "; calc; " + q + q + "b'"
		if got := psQuote(in); got != want {
			t.Fatalf("psQuote(%q) = %q, want %q", in, got, want)
		}
	}
}
