package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/daemon"
	sdkclient "github.com/warren-mesh/warren-mesh/sdk/go/client"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// serveTestEcho is the test binary run as a Warren service: it answers every
// line of a stream with "echo:<line>".
func serveTestEcho() {
	ctx := context.Background()
	service, err := sdkclient.New("")
	if err != nil {
		os.Exit(1)
	}
	go func() { _ = service.Present(ctx, nil) }()
	_ = service.Listen(ctx, func(stream *sdkclient.Stream) {
		defer stream.Close()
		lines := bufio.NewScanner(stream)
		for lines.Scan() {
			if _, err := fmt.Fprintf(stream, "echo:%s\n", lines.Text()); err != nil {
				return
			}
		}
	})
	os.Exit(1)
}

// After a burrow over the preset's TCP link, whose sponsor lists no peers,
// the sponsor opens a stream to a service on the target: the target told the
// sponsor its own address when it joined.
func TestSponsorReachesBurrowedTarget(t *testing.T) {
	r := newBurrowRig(t)
	// The fake SSH drops the first installer reply unless this file exists.
	putTestFile(t, filepath.Join(r.b, "reply-dropped"), "", 0600)
	r.ok(t, r.a, "node", "install", "--preset", "linux-exec", "--artifacts", r.bins, "--trust-key", r.key.String(), "--node", "alpha")
	testwait.For(t, "alpha's tcp and ssh links up", func() bool {
		raw, err := r.run(r.a, "status", "-o", "json")
		var s daemon.Status
		return err == nil && json.Unmarshal([]byte(raw), &s) == nil && s.Links["tcp"].Up && s.Links["ssh"].Up
	})
	out := r.ok(t, r.a, "node", "burrow", "test@target.invalid", "--via", filepath.Join(r.bins, "warren-link-ssh"),
		"--preset", r.second, "--artifacts", r.bins, "--trust-key", r.key.String(), "--node", "beta")
	if !strings.Contains(out, "burrowed beta") {
		t.Fatalf("burrow: %s", out)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	manifest := filepath.Join(r.root, "echo.yaml")
	putTestFile(t, manifest, fmt.Sprintf(`kind: Program
metadata: {name: echo}
spec: {path: %q, env: {WARREN_TEST_ECHO: "1"}}
---
kind: Service
metadata: {name: echo}
spec: {program: echo, allow: ["warren@alpha"]}
`, exe), 0600)
	r.ok(t, r.b, "apply", "-f", manifest)

	sock := filepath.Join(r.runtimeBase(r.a), "inst", "admin", "to", "echo@beta.sock")
	var answer, last string
	func() {
		defer func() {
			if answer != "echo:hello\n" {
				status, _ := r.run(r.a, "status", "-o", "json")
				t.Logf("no stream from the sponsor to the target: %q (%s)\nsponsor status: %s", answer, last, status)
			}
		}()
		testwait.For(t, "a stream from the sponsor to the target", func() bool {
			c, err := net.Dial("unix", sock)
			if err != nil {
				last = err.Error()
				return false
			}
			_ = c.SetDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok safety-net connection deadline, scaled
			_, _ = io.WriteString(c, "hello\n")
			answer, err = bufio.NewReader(c).ReadString('\n')
			_ = c.Close()
			if err != nil {
				last = err.Error()
			}
			return answer == "echo:hello\n"
		})
	}()
	var members membersResponse
	if err := json.Unmarshal([]byte(r.ok(t, r.a, "members", "-o", "json")), &members); err != nil {
		t.Fatal(err)
	}
	addresses := []string{"echo@beta", "warren:echo@beta"}
	for _, m := range members.Members {
		if m.Name == "beta" {
			addresses = append(addresses, "warren:echo@"+m.Key)
		}
	}
	if len(addresses) != 3 {
		t.Fatalf("no one member beta: %+v", members)
	}
	for _, address := range addresses {
		cmd := exec.CommandContext(r.ctx, r.warrenExe, "dial", address)
		cmd.Env, cmd.Stdin = r.env(r.a), strings.NewReader("hello\n")
		if raw, err := cmd.CombinedOutput(); err != nil || string(raw) != "echo:hello\n" {
			t.Errorf("warren dial %s: %v %q", address, err, raw)
		}
	}
	var s daemon.Status
	if err := json.Unmarshal([]byte(r.ok(t, r.a, "status", "-o", "json")), &s); err != nil {
		t.Fatal(err)
	}
	found := false
	for _, route := range s.Routes {
		found = found || (route.Link == "tcp" && route.Member == "beta")
	}
	if !found {
		t.Fatalf("the sponsor has no tcp route to the target: %+v", s.Routes)
	}
}
