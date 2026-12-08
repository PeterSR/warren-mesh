package main

import (
	"archive/tar"
	"compress/gzip"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/daemon"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// Uninstall is the inverse of install, through the same owners. The host has
// mesh "uninstall-a" with a second member and mesh "uninstall-b" alone; a
// second host has the other member. Everything is under temporary
// directories and the systemd tool is a stub.
func TestUninstall(t *testing.T) {
	e := newHostEnv(t)
	host, pa := e.newNode("h"), e.newNode("pa")
	portA, portB, portPA := hostPort(t), hostPort(t), hostPort(t)
	addr := func(p int) string { return fmt.Sprintf("127.0.0.1:%d", p) }
	e.preset(host, e.bins, "--advertise", addr(portA))
	e.preset(pa, e.bins, "--advertise", addr(portPA))
	const meshA, meshB = "unia", "unib"
	if out, err := e.install(host, meshA, "--node", "ha", "--link-shared", e.tcpConfig(host, portA)); err != nil {
		t.Fatalf("install %s: %v\n%s", meshA, err, out)
	}
	e.waitStatus(host, meshA, "a active", up(0))
	e.preset(host, e.bins, "--advertise", addr(portB))
	if out, err := e.install(host, meshB, "--node", "hb", "--link-shared", e.tcpConfig(host, portB)); err != nil {
		t.Fatalf("install %s: %v\n%s", meshB, err, out)
	}
	e.waitStatus(host, meshB, "b active", up(0))
	invite := filepath.Join(host.home, "invite")
	e.ok(host, meshA, "mesh", "invite", "--link", "tcp", "--out", invite)
	if out, err := e.install(pa, meshA, "--node", "pa", "--link-shared", e.tcpConfig(pa, portPA), "--join-file", invite); err != nil {
		t.Fatalf("pa joins: %v\n%s", err, out)
	}
	e.waitStatus(pa, meshA, "pa in a", up(1))
	e.waitStatus(host, meshA, "ha sees pa", up(1))

	worker := func(mesh string) string {
		path := filepath.Join(host.home, "worker-"+mesh+".yaml")
		putTestFile(t, path, "kind: Program\nmetadata: {name: worker}\nspec:\n  path: /bin/sh\n  args: [-c, \"sleep 3000 & trap 'kill $!; exit 0' TERM INT; wait\"]\n", 0o600)
		return path
	}
	workerPID := map[string]int{}
	for _, mesh := range []string{meshA, meshB} {
		e.ok(host, mesh, "apply", "-f", worker(mesh))
		s := e.waitStatus(host, mesh, "worker running", func(s daemon.Status) bool {
			for _, p := range s.Programs {
				if p.Name == "worker" && p.State == "running" && p.PID > 0 {
					return true
				}
			}
			return false
		})
		for _, p := range s.Programs {
			if p.Name == "worker" {
				workerPID[mesh] = p.PID
			}
		}
	}
	alive := func(pid int) bool { return syscall.Kill(pid, 0) == nil }

	unit := func(n *hostNode, mesh string) string {
		return filepath.Join(n.home, "c", "systemd", "user", "warren-exec-"+mesh+".service")
	}
	// What a mesh leaves on a host, except what other meshes share.
	traces := func(n *hostNode, mesh string) []string {
		var found []string
		for _, p := range []string{filepath.Join(n.state, mesh), filepath.Join(n.runtime, mesh), unit(n, mesh),
			filepath.Join(n.lib, "refs", mesh), filepath.Join(n.lib, "refs", mesh+".claims"),
			filepath.Join(n.state, mesh+".uninstall.json")} {
			if _, err := os.Lstat(p); err == nil {
				found = append(found, p)
			}
		}
		return found
	}
	gone := func(n *hostNode, mesh string) {
		t.Helper()
		if found := traces(n, mesh); len(found) != 0 {
			t.Fatalf("%s: %s left behind: %v", n.name, mesh, found)
		}
	}
	archives := func(n *hostNode, mesh string) []string {
		found, _ := filepath.Glob(filepath.Join(n.state, mesh+"-uninstalled-*.tar.gz"))
		return found
	}
	seedBinaries := func(n *hostNode, mesh string) []string {
		s, err := supervisor.ReadSeed(supervisor.SeedPath(filepath.Join(n.state, mesh)))
		if err != nil {
			t.Fatal(err)
		}
		return []string{s.Warren.Current.Path, s.Supervisor.Path}
	}
	binariesA := seedBinaries(host, meshA)

	// A node still in a mesh with others is refused, and nothing changes. The
	// refusal says why.
	out, err := e.run(host, nil, "node", "uninstall", "--mesh", meshA)
	if err == nil || !strings.Contains(out, "would keep a dead member") || !strings.Contains(out, "warren mesh leave") || !strings.Contains(out, "--force") {
		t.Fatalf("uninstall of a mesh with members: %v\n%s", err, out)
	}
	for _, p := range []string{filepath.Join(host.state, meshA, "node.key"), unit(host, meshA), filepath.Join(host.lib, "refs", meshA)} {
		if _, err := os.Lstat(p); err != nil {
			t.Fatalf("a refused uninstall removed %s: %v", p, err)
		}
	}
	if _, err := os.Lstat(filepath.Join(host.state, meshA+".uninstall.json")); err == nil {
		t.Fatal("a refused uninstall left a record")
	}
	if !alive(workerPID[meshA]) {
		t.Fatal("a refused uninstall stopped the program")
	}

	// No mesh is picked for the caller, however few there are.
	if out, err := e.run(host, nil, "node", "uninstall"); err == nil || !strings.Contains(out, "needs --mesh") {
		t.Fatalf("uninstall without a mesh: %v\n%s", err, out)
	}
	// Asked through another state directory than the one the mesh was
	// installed with, it finds nothing and must reach nothing of the live mesh.
	elsewhere := t.TempDir()
	out, err = e.run(host, []string{"WARREN_STATE_DIR=" + elsewhere}, "node", "uninstall", "--mesh", meshA, "--force")
	if err != nil || !strings.Contains(out, "nothing of mesh") {
		t.Fatalf("uninstall through another state directory: %v\n%s", err, out)
	}
	for _, p := range []string{filepath.Join(host.state, meshA, "node.key"), unit(host, meshA), filepath.Join(host.lib, "refs", meshA), filepath.Join(host.runtime, meshA)} {
		if _, err := os.Lstat(p); err != nil {
			t.Fatalf("an uninstall through another state directory removed %s: %v", p, err)
		}
	}
	for _, p := range binariesA {
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("an uninstall through another state directory removed %s: %v", p, err)
		}
	}
	if s, err := e.status(host, meshA); err != nil || s.State != "active" {
		t.Fatalf("%s after the stray uninstall: %+v %v", meshA, s, err)
	}

	// A mesh alone on its node is not refused. The first attempt fails at the
	// supervisor's boot entry; nothing of the mesh is lost by it, and the
	// retry finishes the job and archives once.
	putTestFile(t, filepath.Join(host.home, "fail-disable"), "", 0o600)
	out, err = e.run(host, nil, "node", "uninstall", "--mesh", meshB)
	if err == nil || !strings.Contains(out, "simulated systemctl failure") {
		t.Fatalf("uninstall with a failing supervisor: %v\n%s", err, out)
	}
	if _, err := os.Lstat(filepath.Join(host.state, meshB, "node.key")); err != nil {
		t.Fatalf("a failed uninstall removed the state: %v", err)
	}
	out, err = e.run(host, nil, "node", "uninstall", "--mesh", meshB)
	if err != nil {
		t.Fatalf("retry of the uninstall: %v\n%s", err, out)
	}
	gone(host, meshB)
	zips := archives(host, meshB)
	if len(zips) != 1 || !strings.Contains(out, zips[0]) {
		t.Fatalf("archive %v not named by the output:\n%s", zips, out)
	}
	for _, want := range []string{"removed " + filepath.Join(host.state, meshB), "removed " + filepath.Join(host.runtime, meshB), "removed the boot entry"} {
		if !strings.Contains(out, want) {
			t.Fatalf("output does not say %q:\n%s", want, out)
		}
	}
	if fi, err := os.Stat(zips[0]); err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("archive mode: %v %v", fi, err)
	}
	if names := tarNames(t, zips[0]); !contains(names, meshB+"/node.key") || !contains(names, meshB+"/seed.yaml") {
		t.Fatalf("archive holds %v", names)
	}
	testwait.For(t, "program of b stopped", func() bool { return !alive(workerPID[meshB]) })
	// The binaries a mesh still uses stay, the other mesh runs on, and its
	// unit and refs are still there.
	for _, p := range binariesA {
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("uninstalling %s removed a binary %s used: %v", meshB, meshA, err)
		}
	}
	if s, err := e.status(host, meshA); err != nil || s.State != "active" || s.Members != 2 || !alive(workerPID[meshA]) {
		t.Fatalf("%s after %s was uninstalled: %+v %v", meshA, meshB, s, err)
	}
	for _, p := range []string{unit(host, meshA), filepath.Join(host.lib, "refs", meshA)} {
		if _, err := os.Lstat(p); err != nil {
			t.Fatal(err)
		}
	}

	// A node that has left needs no --force.
	e.ok(pa, meshA, "mesh", "leave")
	testwait.For(t, "pa to restart empty", func() bool {
		s, err := e.status(pa, meshA)
		return err == nil && s.State == "no-mesh"
	})
	out, err = e.run(pa, nil, "node", "uninstall", "--mesh", meshA, "--no-backup")
	if err != nil {
		t.Fatalf("uninstall after leave: %v\n%s", err, out)
	}
	gone(pa, meshA)
	if len(archives(pa, meshA)) != 0 {
		t.Fatal("--no-backup made an archive")
	}
	// The leave told ha, so it needs no force now either, and as the last
	// mesh on the host it takes its binaries with it.
	testwait.For(t, "ha to see pa leave", func() bool {
		s, err := e.status(host, meshA)
		return err == nil && s.Members == 1
	})
	out, err = e.run(host, nil, "node", "uninstall", "--mesh", meshA, "--no-backup")
	if err != nil {
		t.Fatalf("uninstall of the last member: %v\n%s", err, out)
	}
	gone(host, meshA)
	testwait.For(t, "program of a stopped", func() bool { return !alive(workerPID[meshA]) })
	for _, p := range binariesA {
		if _, err := os.Stat(p); err == nil {
			t.Fatalf("the last mesh's uninstall left %s", p)
		}
	}
	if left, _ := filepath.Glob(filepath.Join(host.lib, "sha256", "*")); len(left) != 0 {
		t.Fatalf("binaries left in the library: %v", left)
	}

	// Nothing left to uninstall is not an error, and says so.
	out, err = e.run(host, nil, "node", "uninstall", "--mesh", meshA)
	if err != nil || !strings.Contains(out, "nothing of mesh") {
		t.Fatalf("second uninstall: %v\n%s", err, out)
	}
	if entries, _ := os.ReadDir(host.state); len(entries) != 1 {
		t.Fatalf("state base holds %v, want only the archive of %s", entries, meshB)
	}
}

func contains(list []string, want string) bool {
	for _, s := range list {
		if s == want {
			return true
		}
	}
	return false
}

func tarNames(t *testing.T, path string) []string {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	tr := tar.NewReader(gz)
	var names []string
	for {
		h, err := tr.Next()
		if err == io.EOF {
			return names
		}
		if err != nil {
			t.Fatal(err)
		}
		names = append(names, h.Name)
	}
}
