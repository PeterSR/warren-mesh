package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/daemon"
)

// markerFile writes a Link section of one key the link does not read, so
// nodes on one host (each listening on its own port by flag) can have the
// same section or differ without clashing.
func (e *hostEnv) markerFile(n *hostNode, marker string) string {
	path := filepath.Join(n.home, "tcp-"+marker+".yaml")
	putTestFile(e.t, path, fmt.Sprintf("marker: %s\n", marker), 0o600)
	return "tcp=" + path
}

// A joiner whose Link's shared section differs from its sponsor's gets a
// warning in its log and a note on the link in `warren status`; one whose
// shared section matches gets neither, whatever its own config is.
func TestJoinWithDifferentLinkConfigIsWarned(t *testing.T) {
	e := newHostEnv(t)
	host, pa, pb := e.newNode("h"), e.newNode("pa"), e.newNode("pb")
	portH, portA, portB := hostPort(t), hostPort(t), hostPort(t)
	addr := func(p int) string { return fmt.Sprintf("127.0.0.1:%d", p) }
	e.preset(host, e.bins, "--listen", addr(portH), "--advertise", addr(portH))
	e.preset(pa, e.bins, "--listen", addr(portA), "--advertise", addr(portA))
	e.preset(pb, e.bins, "--listen", addr(portB), "--advertise", addr(portB))
	if out, err := e.install(host, "alpha", "--node", "ha", "--link-shared", e.markerFile(host, "mesh")); err != nil {
		t.Fatalf("install: %v\n%s", err, out)
	}
	e.waitStatus(host, "alpha", "alpha active", up(0))
	invite := func() string {
		path := filepath.Join(host.home, "invite")
		os.Remove(path)
		e.ok(host, "alpha", "mesh", "invite", "--link", "tcp", "--out", path)
		return path
	}
	if out, err := e.install(pa, "alpha", "--node", "pa", "--link-shared", e.markerFile(pa, "other"), "--join-file", invite()); err != nil {
		t.Fatalf("pa joins: %v\n%s", err, out)
	}
	if out, err := e.install(pb, "alpha", "--node", "pb", "--link-shared", e.markerFile(pb, "mesh"), "--link-config", e.markerFile(pb, "pernode"), "--join-file", invite()); err != nil {
		t.Fatalf("pb joins: %v\n%s", err, out)
	}
	hostUp := func(s daemon.Status) bool {
		for _, p := range s.Peers {
			if p.Name == "ha" && p.Up {
				return s.State == "active" && s.Links["tcp"].Up
			}
		}
		return false
	}
	e.waitStatus(pa, "alpha", "pa up", hostUp)
	s := e.waitStatus(pa, "alpha", "pa notes its link", func(s daemon.Status) bool { return s.Links["tcp"].Note != "" })
	t.Logf("note: %s", s.Links["tcp"].Note)
	e.waitStatus(pb, "alpha", "pb up", hostUp)
	time.Sleep(time.Second) // testwait:ok negative check: no note appears on a matching joiner or the sponsor
	if s, _ := e.status(pb, "alpha"); s.Links["tcp"].Note != "" {
		t.Fatalf("a matching joiner got a note: %q", s.Links["tcp"].Note)
	}
	if s, _ := e.status(host, "alpha"); s.Links["tcp"].Note != "" {
		t.Fatalf("the sponsor got a note: %q", s.Links["tcp"].Note)
	}
	log := e.ok(pa, "alpha", "logs", "--tail", "500")
	if !strings.Contains(log, "level=WARN") || !strings.Contains(log, "link shared section differs") {
		t.Fatalf("no warning in the joiner's log:\n%s", log)
	}
}

// --via-config belongs to a temporary plugin given by absolute path; with a
// named link, or on install, it is refused.
func TestViaConfigNeedsAbsoluteVia(t *testing.T) {
	e := newHostEnv(t)
	n := e.newNode("v")
	file := filepath.Join(n.home, "via.yaml")
	putTestFile(t, file, "port: 22\n", 0o600)
	for _, args := range [][]string{
		{"node", "burrow", "t@x.invalid", "--via-config", file},
		{"node", "burrow", "t@x.invalid", "--via", "ssh", "--via-config", file},
		{"node", "install", "--via-config", file},
	} {
		out, err := e.run(n, nil, args...)
		if err == nil || !strings.Contains(out, "--via-config") {
			t.Errorf("%v: %v %s", args, err, out)
		}
	}
}
