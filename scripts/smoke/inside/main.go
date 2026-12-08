// Command inside runs inside the smoke container as the user "smoke" (see
// scripts/smoke/supervisors): it installs Warren under warren-exec from the
// signed linux-exec preset, trusted through the release keys built into warren
// alone, runs a Program, restarts the supervisor and checks the Program was
// adopted, upgrades the Program, switches the supervisor to warren-systemd,
// stops and starts the Program, restarts again, and uninstalls. /smoke holds
// the release files of scripts/release/dryrun.
//
// The container image has no Go toolchain, so scripts/smoke/supervisors builds
// this program on the host (static, for linux and the container's
// architecture) and runs the binary in the container.
package main

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"
)

const (
	smokeDir = "/smoke"
	mesh     = "default"
)

func main() {
	home, err := os.UserHomeDir()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	s := &smoke{home: home, uid: os.Getuid(), poll: 250 * time.Millisecond, settle: 2 * time.Second}
	s.run()
}

type smoke struct {
	home   string
	uid    int
	poll   time.Duration // how often waitfor looks
	settle time.Duration // how long to let a restarted supervisor settle
}

// platform is the <os>-<arch> the release files are named with.
func platform() string { return "linux-" + runtime.GOARCH }

// prefixLines puts prefix before every line of text.
func prefixLines(prefix, text string) string {
	var b strings.Builder
	for _, l := range strings.Split(strings.TrimRight(text, "\n"), "\n") {
		if l == "" && text == "" {
			continue
		}
		b.WriteString(prefix + l + "\n")
	}
	return b.String()
}

// firstLines is `head -n n`.
func firstLines(text string, n int) string {
	ls := strings.SplitAfter(text, "\n")
	if len(ls) > n {
		ls = ls[:n]
	}
	return strings.Join(ls, "")
}

// programYAML is the Program the smoke test applies: sleep for secs seconds.
func programYAML(secs string) string {
	return `apiVersion: warren/v1
kind: Program
metadata: {name: hello}
spec:
  path: /usr/bin/sleep
  args: ["` + secs + `"]
`
}

// capture runs a command and returns its combined output.
func capture(name string, args ...string) (string, error) {
	var out bytes.Buffer
	cmd := exec.Command(name, args...)
	cmd.Stdout, cmd.Stderr = &out, &out
	err := cmd.Run()
	return out.String(), err
}

// show runs a command with its output going to ours.
func show(name string, args ...string) error {
	cmd := exec.Command(name, args...)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	return cmd.Run()
}

// ok runs a command and reports whether it succeeded, output discarded.
func ok(name string, args ...string) bool {
	return exec.Command(name, args...).Run() == nil
}

func step(format string, a ...any) { fmt.Printf("\n== %s\n", fmt.Sprintf(format, a...)) }

func (s *smoke) fail(format string, a ...any) {
	fmt.Fprintf(os.Stderr, "FAIL: %s\n", fmt.Sprintf(format, a...))
	out, _ := capture("warren", "status")
	fmt.Fprint(os.Stderr, prefixLines("  status: ", out))
	out, _ = capture("journalctl", "--user", "--no-pager", "-n", "60")
	fmt.Fprint(os.Stderr, prefixLines("  journal: ", out))
	os.Exit(1)
}

// must runs a command with its output shown and fails the test if it fails.
func (s *smoke) must(name string, args ...string) {
	if err := show(name, args...); err != nil {
		s.fail("%s %s: %v", name, strings.Join(args, " "), err)
	}
}

// waitfor polls cond every s.poll for up to secs seconds.
func (s *smoke) waitfor(what string, secs int, cond func() bool) {
	for i := 0; ; i++ {
		if cond() {
			return
		}
		if i >= secs*4 {
			s.fail("timed out waiting for %s", what)
		}
		time.Sleep(s.poll)
	}
}

func (s *smoke) pidOf(secs string) string {
	out, _ := exec.Command("pgrep", "-u", strconv.Itoa(s.uid), "-f", "-x", "/usr/bin/sleep "+secs).Output()
	first, _, _ := strings.Cut(string(out), "\n")
	return first
}

func (s *smoke) running(secs string) func() bool { return func() bool { return s.pidOf(secs) != "" } }
func (s *smoke) gone(secs string) func() bool    { return func() bool { return s.pidOf(secs) == "" } }
func (s *smoke) statusOK() bool                  { return ok("warren", "status") }

func (s *smoke) program(secs string) {
	file := filepath.Join(s.home, "hello.yaml")
	if err := os.WriteFile(file, []byte(programYAML(secs)), 0o644); err != nil {
		s.fail("%v", err)
	}
	s.must("warren", "apply", "-f", file)
}

// units lists the user units matching a pattern, as `systemctl --user
// list-units --no-legend` does.
func units(pattern string) string {
	out, _ := exec.Command("systemctl", "--user", "list-units", "--no-legend", pattern).Output()
	return string(out)
}

func (s *smoke) run() {
	runtimeDir := fmt.Sprintf("/run/user/%d", s.uid)
	os.Setenv("XDG_RUNTIME_DIR", runtimeDir)
	os.Setenv("DBUS_SESSION_BUS_ADDRESS", "unix:path="+runtimeDir+"/bus")

	plat := platform()
	bin := filepath.Join(s.home, "bin")
	plain := filepath.Join(s.home, "plain")
	for _, d := range []string{bin, plain} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			s.fail("%v", err)
		}
	}
	files, _ := filepath.Glob(smokeDir + "/*-" + plat)
	for _, f := range files {
		data, err := os.ReadFile(f)
		if err != nil {
			s.fail("%v", err)
		}
		name := strings.TrimSuffix(filepath.Base(f), "-"+plat)
		if err := os.WriteFile(filepath.Join(plain, name), data, 0o755); err != nil {
			s.fail("%v", err)
		}
		if err := os.Chmod(filepath.Join(plain, name), 0o755); err != nil {
			s.fail("%v", err)
		}
	}
	warrenData, err := os.ReadFile(filepath.Join(plain, "warren"))
	if err != nil {
		s.fail("no warren-%s among the release files: %v", plat, err)
	}
	if err := os.WriteFile(filepath.Join(bin, "warren"), warrenData, 0o755); err != nil {
		s.fail("%v", err)
	}
	os.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))

	execUnit := "warren-exec-" + mesh + ".service"
	systemdUnit := "warren-systemd-" + mesh + ".service"

	step("install under warren-exec from the signed linux-exec preset")
	// No --trust-key: the release's warren must trust its signing key from the
	// keys built into it alone.
	out, _ := capture("warren", "preset", "keys")
	fmt.Fprint(os.Stdout, prefixLines("  built-in key: ", out))
	s.must("warren", "node", "install", "--preset", smokeDir+"/linux-exec-"+plat+".yaml", "--artifacts", plain, "--node", "smoke")
	if err := show("systemctl", "--user", "is-active", execUnit); err != nil {
		s.fail("the exec supervisor unit is not active")
	}
	s.waitfor("warren status", 30, s.statusOK)
	out, _ = capture("warren", "status")
	fmt.Fprint(os.Stdout, firstLines(out, 20))

	step("run a Program")
	s.program("3600")
	s.waitfor("the Program to run", 30, s.running("3600"))
	first := s.pidOf("3600")
	fmt.Printf("hello runs as pid %s\n", first)

	step("restart the supervisor: the Program is adopted, not restarted")
	s.must("systemctl", "--user", "restart", execUnit)
	s.waitfor("warren after the supervisor restart", 30, s.statusOK)
	time.Sleep(s.settle)
	if s.pidOf("3600") != first {
		s.fail("the Program was restarted or lost across a supervisor restart")
	}

	step("upgrade the Program")
	s.program("3601")
	s.waitfor("the upgraded Program", 30, s.running("3601"))
	s.waitfor("the old Program to stop", 30, s.gone("3600"))

	step("switch the supervisor to warren-systemd")
	s.must("warren", "node", "install", "--supervisor", filepath.Join(plain, "warren-systemd"))
	if err := show("systemctl", "--user", "is-active", systemdUnit); err != nil {
		s.fail("the systemd supervisor unit is not active")
	}
	if ok("systemctl", "--user", "is-active", execUnit) {
		s.fail("the exec supervisor unit is still active after the switch")
	}
	s.waitfor("warren under warren-systemd", 30, s.statusOK)
	s.waitfor("the Program under warren-systemd", 30, s.running("3601"))
	fmt.Fprint(os.Stdout, prefixLines("  ", units("warren-*")))
	if units("warren-"+mesh+"-hello-*") == "" {
		s.fail("the Program does not run in a transient unit")
	}

	step("stop and start the Program")
	s.must("warren", "stop", "hello")
	s.waitfor("the Program to stop", 30, s.gone("3601"))
	s.must("warren", "start", "hello")
	s.waitfor("the Program to start again", 30, s.running("3601"))

	step("restart the systemd supervisor: the Program is adopted")
	second := s.pidOf("3601")
	s.must("systemctl", "--user", "restart", systemdUnit)
	s.waitfor("warren after the restart", 30, s.statusOK)
	time.Sleep(s.settle)
	if s.pidOf("3601") != second {
		s.fail("the Program was restarted or lost across a supervisor restart")
	}

	step("uninstall")
	s.must(filepath.Join(plain, "warren-systemd"), "uninstall", "--mesh", mesh)
	s.waitfor("the Program to stop", 30, s.gone("3601"))
	if strings.TrimSpace(units("warren-*")) != "" {
		s.fail("units remain after uninstall")
	}
	if _, err := os.Stat(filepath.Join(s.home, ".config/systemd/user", systemdUnit)); err == nil {
		s.fail("the boot entry remains")
	}
	if ok("pgrep", "-u", strconv.Itoa(s.uid), "-x", "warren") {
		s.fail("warren still runs after uninstall")
	}

	fmt.Print("\nsmoke test passed\n")
}
