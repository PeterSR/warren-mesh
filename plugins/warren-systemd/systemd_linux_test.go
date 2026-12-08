package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

func TestMain(m *testing.M) {
	if len(os.Args) > 1 && (os.Args[1] == "logged-run" || os.Args[1] == "record-logs") {
		if err := run(os.Args[1:]); err != nil {
			os.Exit(1)
		}
		os.Exit(0)
	}
	// Launched as a program by a test: become unreadable to the user's
	// other processes and run until stopped.
	if os.Getenv(nondumpableEnv) != "" {
		if err := unix.Prctl(unix.PR_SET_DUMPABLE, 0, 0, 0, 0); err != nil {
			os.Exit(2)
		}
		fmt.Println("ready")
		time.Sleep(time.Hour) // testwait:ok runs until the test stops it
	}
	os.Exit(m.Run())
}

const nondumpableEnv = "SYSTEMD_TEST_NONDUMPABLE"

// A unit's process that is not dumpable has an environment and executable
// the supervisor cannot read. It is the launch's (its unit is), so Inspect
// reports it as unverifiable with its pid and Stop ends it.
func TestStopEndsUnreadableUnit(t *testing.T) {
	needUserManager(t)
	if os.Geteuid() == 0 {
		t.Skip("root reads the environment of a process that is not dumpable")
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	sum, err := supervisor.HashFile(exe)
	if err != nil {
		t.Fatal(err)
	}
	l := supervisor.Launch{Binary: supervisor.Binary{Path: exe, SHA256: sum}, Mesh: "systemdtest", Program: "app", Instance: "i1",
		Nonce: supervisor.Nonce(), Env: map[string]string{nondumpableEnv: "1"}, Log: filepath.Join(t.TempDir(), "log")}
	var b backend
	ctx := context.Background()
	t.Cleanup(func() { _ = b.Stop(context.Background(), l, 0) })
	if err := b.Start(ctx, l); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "the program to be ready", func() bool {
		raw, _ := os.ReadFile(l.Log)
		return strings.Contains(string(raw), "ready")
	})
	p, err := b.Inspect(ctx, l)
	if !errors.Is(err, supervisor.ErrUnverifiable) || p.PID <= 1 || p.Running {
		t.Fatalf("inspect: %+v, %v", p, err)
	}
	if err := b.Stop(ctx, l, time.Second); err != nil {
		t.Fatalf("stop: %v", err)
	}
	if err := syscall.Kill(p.PID, 0); !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("pid %d still runs after stop: %v", p.PID, err)
	}
	if p, err := b.Inspect(ctx, l); err != nil || p.Running {
		t.Fatalf("after stop: %+v %v", p, err)
	}
}

func TestRunArgsRemainAfterExit(t *testing.T) {
	l := supervisor.Launch{Mesh: "m", Program: "warren", Instance: "i1", Nonce: supervisor.Nonce(), Log: "/x/log"}
	args := runArgs(l, "/bin/exe", "")
	if !slices.Contains(args, "--property=RemainAfterExit=yes") {
		t.Fatalf("argv %v lacks RemainAfterExit", args)
	}
}

// needUserManager skips a test that starts transient units unless
// WARREN_TEST_SYSTEMD=1 says the user manager it reaches is a disposable
// one (scripts/smoke runs these inside a container), so a plain go test
// never adds units to a developer's own session.
func needUserManager(t *testing.T) {
	t.Helper()
	if os.Getenv("WARREN_TEST_SYSTEMD") != "1" {
		t.Skip("set WARREN_TEST_SYSTEMD=1 to run against a disposable user manager")
	}
	// Asked to test against a user manager, its absence is a failure: a
	// smoke run must not pass with nothing tested.
	if out, err := exec.Command("systemctl", "--user", "show", "--property=Version").CombinedOutput(); err != nil {
		t.Fatalf("WARREN_TEST_SYSTEMD=1 but no user systemd manager: %v %s", err, out)
	}
	if _, err := exec.LookPath("systemd-run"); err != nil {
		t.Fatal("WARREN_TEST_SYSTEMD=1 but no systemd-run")
	}
}

func TestInspectKeepsCleanExitStatus(t *testing.T) {
	needUserManager(t)
	sh, err := exec.LookPath("sh")
	if err != nil {
		t.Skip(err)
	}
	sh, _ = filepath.EvalSymlinks(sh)
	sum, err := supervisor.HashFile(sh)
	if err != nil {
		t.Fatal(err)
	}
	l := supervisor.Launch{Binary: supervisor.Binary{Path: sh, SHA256: sum}, Mesh: "systemdtest", Program: "warren", Instance: "i1",
		Nonce: supervisor.Nonce(), Args: []string{"-c", "exit 0"}, Log: filepath.Join(t.TempDir(), "log")}
	var b backend
	ctx := context.Background()
	t.Cleanup(func() { _ = b.Stop(context.Background(), l, 0) })
	if err := b.Start(ctx, l); err != nil {
		t.Fatal(err)
	}
	var p supervisor.Process
	testwait.For(t, "the unit to exit", func() bool {
		var err error
		p, err = b.Inspect(ctx, l)
		if err != nil {
			t.Fatal(err)
		}
		return !p.Running
	})
	if p.Exit == nil || p.Exit.Code == nil || *p.Exit.Code != 0 {
		t.Fatalf("clean exit lost its status: %+v", p)
	}
	if err := b.Stop(ctx, l, 0); err != nil {
		t.Fatal(err)
	}
	if p, err := b.Inspect(ctx, l); err != nil || p.Running || p.Exit != nil {
		t.Fatalf("unit remains after Stop: %+v %v", p, err)
	}
}

const awkwardSecret = "p\"a\\ss $HOME %h 'x'\ttab\r\nline2 é"

func TestRunArgsCarryNoSecretValues(t *testing.T) {
	l := supervisor.Launch{Mesh: "m", Program: "app", Instance: "i1", Nonce: supervisor.Nonce(), Log: "/x/log",
		Env: map[string]string{"PLAIN": "visible"}, SecretEnv: map[string]string{"DB_PASSWORD": awkwardSecret, "PLAIN": "shadowed"}}
	args := runArgs(l, "/bin/exe", "/run/x/env")
	joined := strings.Join(args, "\x00")
	if strings.Contains(joined, "DB_PASSWORD") || strings.Contains(joined, "ss $HOME") || strings.Contains(joined, "shadowed") {
		t.Fatalf("argv carries a secret: %v", args)
	}
	if !slices.Contains(args, "--setenv=PLAIN=visible") || !slices.Contains(args, "--property=EnvironmentFile=/run/x/env") {
		t.Fatalf("argv: %v", args)
	}
}

func TestSecretEnvFilePrivateAndRemoved(t *testing.T) {
	rt := filepath.Join(t.TempDir(), "r")
	l := supervisor.Launch{Mesh: "m", Program: "app", Instance: "i1", Nonce: supervisor.Nonce(),
		SecretEnv: map[string]string{"DB_PASSWORD": awkwardSecret}}
	path, cleanup, err := backend{runtime: rt}.secretEnvFile(l)
	if err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(path)
	if err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("env file: %v %v", fi, err)
	}
	if err := supervisor.CheckPrivateDir(filepath.Dir(path)); err != nil {
		t.Fatal(err)
	}
	cleanup()
	if _, err := os.Stat(path); err == nil {
		t.Fatal("env file survived cleanup")
	}
	// A directory that is not private is refused.
	if err := os.Chmod(filepath.Join(rt, "systemd-env"), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, _, err := (backend{runtime: rt}).secretEnvFile(l); err == nil {
		t.Fatal("a world-readable directory was accepted")
	}
}

// The values reach the unit through the EnvironmentFile, with awkward
// characters intact, the file is gone once Start returns, and /proc shows
// no value on the systemd-run or unit command line.
func TestSecretEnvThroughSystemd(t *testing.T) {
	needUserManager(t)
	sh, err := exec.LookPath("sh")
	if err != nil {
		t.Skip(err)
	}
	sh, _ = filepath.EvalSymlinks(sh)
	sum, err := supervisor.HashFile(sh)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	out := filepath.Join(dir, "out")
	rt := filepath.Join(dir, "r")
	l := supervisor.Launch{Binary: supervisor.Binary{Path: sh, SHA256: sum}, Mesh: "systemdtest2", Program: "secretenv", Instance: "i1",
		Nonce: supervisor.Nonce(), Args: []string{"-c", `printf %s "$DB_PASSWORD" > "$0"`, out}, Log: filepath.Join(dir, "log"),
		SecretEnv: map[string]string{"DB_PASSWORD": awkwardSecret}}
	b := backend{runtime: rt}
	ctx := context.Background()
	t.Cleanup(func() { _ = b.Stop(context.Background(), l, 0) })
	if err := b.Start(ctx, l); err != nil {
		t.Fatal(err)
	}
	if ents, _ := os.ReadDir(filepath.Join(rt, "systemd-env")); len(ents) != 0 {
		t.Fatalf("env file left after Start: %v", ents)
	}
	var got []byte
	testwait.For(t, "the unit to write the value", func() bool {
		var err error
		got, err = os.ReadFile(out)
		return err == nil && len(got) > 0
	})
	if string(got) != awkwardSecret {
		t.Fatalf("the unit saw %q, want %q", got, awkwardSecret)
	}
}

func TestSweepRemovesLeftoverEnvFiles(t *testing.T) {
	rt := filepath.Join(t.TempDir(), "r")
	l := supervisor.Launch{Mesh: "m", Program: "app", Instance: "i1", Nonce: supervisor.Nonce(), SecretEnv: map[string]string{"A": "b"}}
	b := backend{runtime: rt}
	path, _, err := b.secretEnvFile(l)
	if err != nil {
		t.Fatal(err)
	}
	b.sweepEnvFiles()
	if _, err := os.Stat(path); err != nil {
		t.Fatal("a fresh env file was swept")
	}
	old := time.Now().Add(-time.Minute) // testwait:ok a timestamp in the past, not a wait
	if err := os.Chtimes(path, old, old); err != nil {
		t.Fatal(err)
	}
	b.sweepEnvFiles()
	if _, err := os.Stat(path); err == nil {
		t.Fatal("leftover env file survived the sweep")
	}
}

func TestParseStartKeepsMicrosecondsAndRoundsWholeSecondsUp(t *testing.T) {
	exact := parseStart("Thu 2026-12-03 10:00:00.123456 UTC")
	if want := time.Date(2026, 12, 3, 10, 0, 0, 123456000, time.UTC); !exact.Equal(want) {
		t.Fatalf("microsecond start %v, want %v", exact, want)
	}
	// An older systemd cuts the start to the second: it counts as the end of
	// that second, so the program is never taken for older than it is.
	whole := parseStart("Thu 2026-12-03 10:00:00 UTC")
	if want := time.Date(2026, 12, 3, 10, 0, 1, 0, time.UTC); !whole.Equal(want) {
		t.Fatalf("whole-second start %v, want %v", whole, want)
	}
	for _, bad := range []string{"", "n/a", "garbage"} {
		if !parseStart(bad).IsZero() {
			t.Fatalf("%q parsed", bad)
		}
	}
}

// A systemctl that does not know --timestamp=us+utc is asked again without it,
// and not with it again.
func TestShowFallsBackWhenSystemctlLacksMicrosecondTimestamps(t *testing.T) {
	old := ctl
	t.Cleanup(func() { ctl = old; noMicroTimestamps.Store(false) })
	var asked [][]string
	ctl = func(ctx context.Context, args ...string) ([]byte, error) {
		asked = append(asked, args)
		if slices.Contains(args, "--timestamp=us+utc") {
			return []byte("systemctl: unrecognized option '--timestamp=us+utc'\n"), errors.New("exit status 1")
		}
		return []byte("Id=warren-m-p-i1-n.service\nLoadState=loaded\nMainPID=7\nExecMainCode=0\nExecMainStatus=0\nExecMainStartTimestamp=Thu 2026-12-03 10:00:00 UTC\n"), nil
	}
	l := supervisor.Launch{Mesh: "m", Program: "p", Instance: "i1", Nonce: "n"}
	for range 2 {
		u, err := show(t.Context(), l)
		if err != nil || u.pid != 7 || !u.since.Equal(time.Date(2026, 12, 3, 10, 0, 1, 0, time.UTC)) {
			t.Fatalf("show %+v %v", u, err)
		}
	}
	if len(asked) != 3 {
		t.Fatalf("systemctl asked %d times, want 3 (with, without, without): %v", len(asked), asked)
	}
}

// Any other systemctl error leaves microsecond timestamps on: only a
// refusal of the option itself turns them off.
func TestShowKeepsMicrosecondTimestampsAfterOtherErrors(t *testing.T) {
	old := ctl
	t.Cleanup(func() { ctl = old; noMicroTimestamps.Store(false) })
	ctl = func(ctx context.Context, args ...string) ([]byte, error) {
		return []byte("Failed to connect to bus: No such file or directory\n"), errors.New("exit status 1")
	}
	l := supervisor.Launch{Mesh: "m", Program: "p", Instance: "i1", Nonce: "n"}
	if _, err := show(t.Context(), l); err == nil {
		t.Fatal("show hid the error")
	}
	if noMicroTimestamps.Load() {
		t.Fatal("an unrelated error turned microsecond timestamps off")
	}
}

// systemd before 251 prints the local zone: a letter abbreviation or, for
// zones that have none, a numeric offset with minutes. Both parse (a letter
// abbreviation other than UTC is read in the host's own zone, which is where
// systemd printed it).
func TestParseStartLocalZones(t *testing.T) {
	for _, c := range []struct {
		in   string
		want time.Time
	}{
		{"Thu 2026-12-03 10:00:00 UTC", time.Date(2026, 12, 3, 10, 0, 1, 0, time.UTC)},
		{"Thu 2026-12-03 15:45:00 +0545", time.Date(2026, 12, 3, 10, 0, 1, 0, time.UTC)}, // Asia/Kathmandu
		{"Thu 2026-12-03 13:30:00 +0330", time.Date(2026, 12, 3, 10, 0, 1, 0, time.UTC)}, // Asia/Tehran
		{"Thu 2026-12-03 15:45:00.250000 +0545", time.Date(2026, 12, 3, 10, 0, 0, 250_000_000, time.UTC)},
	} {
		if got := parseStart(c.in); !got.Equal(c.want) {
			t.Errorf("%q: %v, want %v", c.in, got.UTC(), c.want)
		}
	}
}
