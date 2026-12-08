package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor/process"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor/userunit"
	"github.com/warren-mesh/warren-mesh/sdk/go/version"
)

func run(args []string) error {
	if ok, err := process.RunHelper(args); ok {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	cmd := supervisor.Commands{Name: "systemd", Version: version.Version, BackendName: "systemd",
		Backend: func(seed supervisor.Seed) supervisor.Backend {
			b := backend{runtime: seed.RuntimeDir, live: newLiveUnits()}
			b.sweepEnvFiles()
			return b
		}, Boot: userunit.Boot{Plugin: "systemd"}}
	return cmd.RunCommand(ctx, args)
}

// backend runs programs as transient user units. runtime is the per-mesh
// runtime directory, where the 0600 environment files of a start live for
// the moment systemd-run takes to read them. live, when set, remembers the
// main process of each unit Inspect found running (see liveUnits).
type backend struct {
	runtime string
	live    *liveUnits
}

func unit(l supervisor.Launch) string {
	return fmt.Sprintf("warren-%s-%s-%s-%s.service", l.Mesh, l.Program, l.Instance, l.Nonce)
}

// ctl runs systemctl --user. A variable so a test can stand in for systemd.
var ctl = func(ctx context.Context, args ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	return exec.CommandContext(ctx, "systemctl", append([]string{"--user"}, args...)...).CombinedOutput()
}

func (b backend) Start(ctx context.Context, l supervisor.Launch) error {
	if err := l.Binary.Verify(); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(l.Log), 0700); err != nil {
		return err
	}
	f, err := os.OpenFile(l.Log, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	f.Close()
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	envFile, cleanup, err := b.secretEnvFile(l)
	if err != nil {
		return err
	}
	defer cleanup()
	args := runArgs(l, exe, envFile)
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	if out, err := exec.CommandContext(ctx, "systemd-run", args...).CombinedOutput(); err != nil {
		return fmt.Errorf("start %s: %w: %s", unit(l), err, out)
	}
	return nil
}

// secretEnvFile writes the launch's secret environment into a private
// EnvironmentFile (mode 0600, in a private directory below the runtime
// directory), so the values never appear on a command line, which any
// process of the user can read in /proc. It returns "" when there are none.
// cleanup removes the file and is safe to call whatever happened.
func (b backend) secretEnvFile(l supervisor.Launch) (string, func(), error) {
	secrets := secretNames(l)
	if len(secrets) == 0 {
		return "", func() {}, nil
	}
	if b.runtime == "" {
		return "", nil, errors.New("no runtime directory for the secret environment")
	}
	dir := filepath.Join(b.runtime, "systemd-env")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", nil, err
	}
	if err := supervisor.CheckPrivateDir(dir); err != nil {
		return "", nil, err
	}
	path := filepath.Join(dir, unit(l)+".env")
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return "", nil, err
	}
	cleanup := func() { _ = os.Remove(path) }
	if _, err := f.WriteString(environmentFile(secrets, l.Environment())); err != nil {
		f.Close()
		cleanup()
		return "", nil, err
	}
	if err := f.Close(); err != nil {
		cleanup()
		return "", nil, err
	}
	return path, cleanup, nil
}

const envFileMaxAge = 8*time.Second + 30*time.Second

// sweepEnvFiles removes environment files a crashed start left behind.
func (b backend) sweepEnvFiles() {
	if b.runtime == "" {
		return
	}
	dir := filepath.Join(b.runtime, "systemd-env")
	if supervisor.CheckPrivateDir(dir) != nil {
		return
	}
	// Only files older than a start can take (the systemd-run timeout plus
	// margin): this runs before the supervisor lock, so a concurrent
	// supervisor's fresh file must stay.
	files, _ := filepath.Glob(filepath.Join(dir, "*.env"))
	for _, f := range files {
		if fi, err := os.Lstat(f); err == nil && time.Since(fi.ModTime()) > envFileMaxAge {
			_ = os.Remove(f)
		}
	}
}

// secretNames lists the environment names that come from SecretEnv alone,
// as Launch.Environment applies them.
func secretNames(l supervisor.Launch) []string {
	plain := supervisor.Launch{Env: l.Env, Mesh: l.Mesh, Nonce: l.Nonce}.Environment()
	var out []string
	for k := range l.SecretEnv {
		if _, taken := plain[k]; !taken && !strings.HasPrefix(strings.ToUpper(k), "WARREN_") {
			out = append(out, k)
		}
	}
	slices.Sort(out)
	return out
}

// environmentFile renders NAME="value" lines in systemd's EnvironmentFile
// syntax. Inside double quotes systemd honours only \\ and \" as escapes;
// newlines and other characters stay literal.
func environmentFile(names []string, env map[string]string) string {
	var b strings.Builder
	for _, k := range names {
		b.WriteString(k + `="`)
		for _, r := range env[k] {
			switch {
			case r == '\\' || r == '"':
				b.WriteByte('\\')
				b.WriteRune(r)
			default:
				b.WriteRune(r)
			}
		}
		b.WriteString("\"\n")
	}
	return b.String()
}

// runArgs builds the systemd-run argv. RemainAfterExit keeps the unit loaded
// after a clean exit so Inspect can still read the exit status; Stop removes
// it with stop and reset-failed.
func runArgs(l supervisor.Launch, exe, envFile string) []string {
	args := []string{"--user", "--unit=" + unit(l), "--service-type=exec", "--quiet", "--expand-environment=no",
		"--property=KillMode=control-group", "--property=Restart=no", "--property=RemainAfterExit=yes",
		"--property=StandardOutput=append:" + l.Log, "--property=StandardError=inherit"}
	if l.Dir != "" {
		args = append(args, "--working-directory="+l.Dir)
	}
	// Secret values are never put on the command line: they come from
	// envFile (EnvironmentFile=, read by systemd when it starts the unit).
	secret := map[string]bool{}
	for _, k := range secretNames(l) {
		secret[k] = true
	}
	for k, v := range l.Environment() {
		if !secret[k] {
			args = append(args, "--setenv="+k+"="+v)
		}
	}
	if envFile != "" {
		args = append(args, "--property=EnvironmentFile="+strings.ReplaceAll(envFile, "%", "%%"))
	}
	args = append(args, "--", exe, process.LoggedRunCommand, l.Binary.Path, l.Binary.SHA256)
	return append(args, l.Args...)
}

// Inspect reports the unit's main process. Systemd says which pid is the
// unit's main process, or how it exited (RemainAfterExit keeps the status).
// The pid is judged by process.Observe, the SDK's one observation rule: an
// exit is decided by a process handle opened before any read, never by a
// read that failed or came back short, and every other read (environment,
// executable) only counts if the process is alive after it. A process that
// stays unreadable because it is not dumpable is the unit's, so the
// launch's, and Inspect returns ErrUnverifiable with its pid.
//
// When the process has exited and systemd has not recorded it yet, Inspect
// waits for systemd's status rather than report an exit without one. When
// an observation fails and systemd no longer reports that pid (the process
// ended and another took its pid), systemd is asked afresh.
//
// A unit's main process that Inspect found running is remembered with a
// handle on it (b.live). While that handle shows the process alive, the
// unit's main pid cannot have changed (Restart=no, and a unit has one main
// process), so later Inspects observe it without asking systemd: the
// supervisor inspects every launch several times a second, and each
// systemctl is a fork plus a request to the user manager.
func (b backend) Inspect(ctx context.Context, l supervisor.Launch) (supervisor.Process, error) {
	if p, ok := b.live.inspect(ctx, l); ok {
		return p, nil
	}
	for asked := 0; ; asked++ {
		u, err := show(ctx, l)
		if err != nil {
			return supervisor.Process{}, err
		}
		if u.notFound {
			return supervisor.Process{}, nil
		}
		if u.pid == 0 {
			return supervisor.Process{Exit: u.exit()}, nil
		}
		p, err := process.Observe(ctx, l, u.pid, func(ctx context.Context) (*supervisor.Exit, error) {
			return exitAfter(ctx, l, u.pid)
		})
		if err != nil && asked == 0 {
			if now, qerr := show(ctx, l); qerr == nil && now.pid != u.pid {
				continue
			}
		}
		if err != nil {
			return p, fmt.Errorf("unit %s: %w", unit(l), err)
		}
		if p.Running {
			p.Since = u.since
			b.live.remember(l, u.pid, u.since)
		}
		return p, nil
	}
}

// unitState is what systemd reports of a launch's unit.
type unitState struct {
	notFound     bool
	pid          int
	code, status string
	since        time.Time
}

func (u unitState) exit() *supervisor.Exit {
	switch u.code {
	case "1":
		code, _ := strconv.Atoi(u.status)
		return &supervisor.Exit{Code: &code, At: time.Now()}
	case "2", "3":
		return &supervisor.Exit{Signal: u.status, At: time.Now()}
	}
	return nil
}

func show(ctx context.Context, l supervisor.Launch) (unitState, error) {
	args := []string{"show", "--property=Id,LoadState,MainPID,ActiveState,ExecMainCode,ExecMainStatus,ExecMainStartTimestamp", unit(l)}
	if !noMicroTimestamps.Load() {
		args = slices.Insert(args, 1, "--timestamp=us+utc")
	}
	out, err := ctl(ctx, args...)
	if err != nil && !noMicroTimestamps.Load() && strings.Contains(string(out), "--timestamp") {
		// systemd before 247 does not know --timestamp: ask the old way
		// from now on.
		noMicroTimestamps.Store(true)
		return show(ctx, l)
	}
	fields := map[string]string{}
	for _, line := range strings.Split(string(out), "\n") {
		k, v, ok := strings.Cut(line, "=")
		if ok {
			fields[k] = v
		}
	}
	if fields["LoadState"] == "not-found" {
		return unitState{notFound: true}, nil
	}
	if err != nil {
		return unitState{}, fmt.Errorf("inspect %s: %w: %s", unit(l), err, out)
	}
	if fields["Id"] != unit(l) {
		return unitState{}, errors.New("unit identity mismatch")
	}
	u := unitState{code: fields["ExecMainCode"], status: fields["ExecMainStatus"]}
	u.pid, _ = strconv.Atoi(fields["MainPID"])
	u.since = parseStart(fields["ExecMainStartTimestamp"])
	return u, nil
}

// noMicroTimestamps is set once systemctl turns out not to know
// --timestamp=us+utc. systemctl accepts the option from systemd 247, but
// show honours it only from 251: on 247 to 250 the value still comes back
// in whole local seconds, which parseStart reads as well.
var noMicroTimestamps atomic.Bool

// parseStart reads systemd's ExecMainStartTimestamp: with a systemd that
// honours --timestamp=us+utc (251 and later) "Thu 2026-12-03 10:00:00.123456
// UTC"; otherwise (a flag systemctl refuses, or accepts and show ignores,
// 247 to 250) whole local seconds, "Thu 2026-12-03 11:00:00 CET", whose zone
// may be a letter abbreviation or a numeric offset such as "+0545". A value
// without a fraction is a start cut to whole seconds: the real start lies up
// to a second after it, so it counts as the end of that second. The start
// is shown in the status and nothing more: how long a program has run, and
// whether it is new, are judged from Warren's own observations. A value that
// cannot be read is the zero time (no start), which blocks nothing.
func parseStart(v string) time.Time {
	t, err := time.ParseInLocation("Mon 2006-01-02 15:04:05.999999 MST", v, time.Local)
	if err != nil {
		t, err = time.ParseInLocation("Mon 2006-01-02 15:04:05.999999 -0700", v, time.Local)
	}
	if err != nil {
		return time.Time{}
	}
	if !strings.Contains(v, ".") {
		t = t.Add(time.Second)
	}
	return t
}

// exitWait bounds how long Inspect waits for systemd to record the exit of
// a main process that has exited.
const exitWait = 2 * time.Second

// exitAfter is the status systemd records for the unit's main process pid,
// which has exited: systemd reaps it and then clears MainPID. A unit that
// is gone meanwhile (stopped) has no status.
func exitAfter(ctx context.Context, l supervisor.Launch, pid int) (*supervisor.Exit, error) {
	deadline := time.Now().Add(exitWait)
	// Each look forks systemctl, so the pause doubles from 10 ms to 200 ms.
	pause := 10 * time.Millisecond
	for {
		u, err := show(ctx, l)
		if err != nil {
			return nil, err
		}
		if u.notFound {
			return nil, nil
		}
		if u.pid == 0 {
			return u.exit(), nil
		}
		if u.pid != pid {
			return nil, fmt.Errorf("main pid %d exited and systemd reports pid %d", pid, u.pid)
		}
		if !time.Now().Before(deadline) {
			return nil, fmt.Errorf("main pid %d exited and systemd has not recorded its status yet", pid)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(pause):
		}
		pause = min(pause*2, 200*time.Millisecond)
	}
}

func (b backend) Stop(ctx context.Context, l supervisor.Launch, grace time.Duration) error {
	if !supervisor.ValidNonce(l.Nonce) {
		return nil
	}
	p, err := b.inspectToStop(ctx, l)
	if err != nil {
		return err
	}
	if p.Running && grace > 0 {
		if out, err := ctl(ctx, "kill", "--signal=TERM", unit(l)); err != nil {
			return fmt.Errorf("signal %s: %w: %s", unit(l), err, out)
		}
		deadline := time.Now().Add(grace)
		for p.Running && time.Now().Before(deadline) {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(30 * time.Millisecond):
			}
			p, err = b.inspectToStop(ctx, l)
			if err != nil {
				return err
			}
		}
	}
	if p.Running {
		if out, err := ctl(ctx, "kill", "--signal=KILL", unit(l)); err != nil {
			return fmt.Errorf("kill %s: %w: %s", unit(l), err, out)
		}
	}
	defer b.live.forget(l)
	if out, err := ctl(ctx, "stop", unit(l)); err != nil && !strings.Contains(string(out), "not loaded") {
		return fmt.Errorf("stop %s: %w: %s", unit(l), err, out)
	}
	_, _ = ctl(ctx, "reset-failed", unit(l))
	return nil
}

// inspectToStop is Inspect for Stop: the unit's process that runs another
// image than the launch's binary, or whose image cannot be read, is running,
// to be ended like any other. Stop signals it through its unit.
func (b backend) inspectToStop(ctx context.Context, l supervisor.Launch) (supervisor.Process, error) {
	p, err := b.Inspect(ctx, l)
	if errors.Is(err, supervisor.ErrImageMismatch) || errors.Is(err, supervisor.ErrUnverifiable) {
		return supervisor.Process{PID: p.PID, Running: true}, nil
	}
	return p, err
}
