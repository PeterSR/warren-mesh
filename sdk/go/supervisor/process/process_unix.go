//go:build unix

package process

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/internal/procobs"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
)

type execBackend struct {
	dir string
	mu  sync.Mutex
	// waiters lets Stop wait for Start's exit recorder before the launch
	// files are removed, so a late .exit write cannot leak a file.
	waiters map[string]chan struct{}
	// born and stopAt use the monotonic clock. A launch helper waits at most
	// 5s for its lock, so a .stop with no .pid is garbage once 15s have
	// passed since this process wrote it, or, for one an earlier supervisor
	// left, since this process started. Wall-clock file times are never used.
	born   time.Time
	stopAt map[string]time.Time
	swept  bool
	// afterFreeze is a test seam, nil in production: killGroup calls it once
	// the group is frozen.
	afterFreeze func()
	// logf, when set, receives what a stop notes: a descendant it cannot
	// signal. New sets it to the default slog logger, the one the supervisor
	// itself falls back to: Backend factories get only the Seed, and a
	// logger of the supervisor's Config would need new plumbing.
	logf func(format string, args ...any)
}

const helperWindow = 15 * time.Second

// processRecord is what the launch helper records before it execs the
// program: its pid, its start identity and the boot it runs in (procobs).
// BootID is empty in a record an earlier version wrote.
type processRecord struct {
	PID      int
	Identity string
	BootID   string `json:",omitempty"`
	Since    time.Time
	// HelperPID and HelperIdentity name the launch's record-logs helper, which
	// the launch helper starts before it execs the program. A stop spares it
	// when it kills the program's processes, so the lines still in the pipe
	// are recorded. Both are empty in a record an earlier version wrote.
	HelperPID      int    `json:",omitempty"`
	HelperIdentity string `json:",omitempty"`
}

// New is the backend for the mesh of seed. Launch records live in
// `<state>/exec-launches`.
func New(seed supervisor.Seed) supervisor.Backend {
	return &execBackend{dir: filepath.Join(seed.StateDir, "exec-launches"), waiters: map[string]chan struct{}{}, stopAt: map[string]time.Time{}, born: time.Now(),
		logf: func(format string, args ...any) { slog.Warn(fmt.Sprintf(format, args...)) }}
}

func (b *execBackend) base(l supervisor.Launch) string { return filepath.Join(b.dir, l.Nonce) }

func processLock(ctx context.Context, base string) (*os.File, error) {
	return fsutil.LockFile(ctx, base+".lock")
}

// Start launches l as a new process and returns once it is recorded.
func (b *execBackend) Start(ctx context.Context, l supervisor.Launch) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := l.Binary.Verify(); err != nil {
		return err
	}
	if err := os.MkdirAll(b.dir, 0o700); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(l.Log), 0o700); err != nil {
		return err
	}
	log, err := os.OpenFile(l.Log, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer log.Close()
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	base := b.base(l)
	args := append([]string{LaunchCommand, base, l.Binary.Path, l.Binary.SHA256}, l.Args...)
	starts.Add(1)
	cmd := exec.Command(exe, args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Dir, cmd.Stdout, cmd.Stderr, cmd.Env = l.Dir, log, log, processEnv(l)
	if err := cmd.Start(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	done := make(chan struct{})
	b.mu.Lock()
	b.waiters[l.Nonce] = done
	b.mu.Unlock()
	go func() {
		defer func() {
			b.mu.Lock()
			delete(b.waiters, l.Nonce)
			b.mu.Unlock()
		}()
		_ = cmd.Wait()
		if exitRecorded != nil {
			exitRecorded()
		}
		exit := supervisor.Exit{At: time.Now()}
		status := cmd.ProcessState.Sys().(syscall.WaitStatus)
		if status.Signaled() {
			exit.Signal = status.Signal().String()
		} else {
			code := cmd.ProcessState.ExitCode()
			exit.Code = &code
		}
		data, _ := json.Marshal(exit)
		_ = fsutil.WriteAtomic(base+".exit", data, 0o600)
		close(done)
	}()
	// The launcher records identity before exec. Wait for either its
	// record or exit so a following Inspect cannot mistake a launch in
	// progress for a failed process.
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		if _, err := os.Stat(base + ".pid"); err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-done:
			return nil
		case <-tick.C:
		}
	}
}

// exitRecorded is a test seam: it runs after the exit recorder has reaped
// a launch and before it writes the status.
var exitRecorded func()

func processEnv(l supervisor.Launch) []string {
	env := l.Environment()
	for _, name := range []string{"PATH", "HOME", "USERPROFILE", "SystemRoot", "TEMP", "TMP", "TMPDIR", "GOTMPDIR", "LANG"} {
		if _, ok := env[name]; !ok {
			if value, ok := os.LookupEnv(name); ok {
				env[name] = value
			}
		}
	}
	out := make([]string, 0, len(env))
	for k, v := range env {
		out = append(out, k+"="+v)
	}
	return out
}

func launchProcess(args []string) error {
	if len(args) < 3 || !supervisor.ValidNonce(os.Getenv("WARREN_LAUNCH")) ||
		filepath.Base(args[0]) != os.Getenv("WARREN_LAUNCH") {
		return errors.New("invalid launch invocation")
	}
	base, path, digest := args[0], args[1], args[2]
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	lock, err := processLock(ctx, base)
	if err != nil {
		return err
	}
	defer lock.Close()
	if _, err := os.Stat(base + ".stop"); !errors.Is(err, os.ErrNotExist) {
		return errors.New("launch was retired")
	}
	pid := os.Getpid()
	identity, err := procobs.Identity(pid)
	if err != nil {
		return err
	}
	boot, _ := procobs.BootID()
	record := processRecord{PID: pid, Identity: identity, BootID: boot, Since: time.Now()}
	write := func() error {
		raw, err := json.Marshal(record)
		if err != nil {
			return err
		}
		return fsutil.WriteAtomic(base+".pid", raw, 0o600)
	}
	if err := write(); err != nil {
		return err
	}
	// The launch lock is held until the exec, so no stop reads the record
	// between this one and the one with the helper.
	return execLogged(supervisor.Binary{Path: path, SHA256: digest}, args[3:], func(helper int) error {
		id, err := procobs.Identity(helper)
		if err != nil {
			return nil // the helper is gone already: nothing to spare
		}
		record.HelperPID, record.HelperIdentity = helper, id
		return write()
	})
}

// Inspect finds the process of l, matching its full identity. The verdict
// is procobs.Observe's (see observe_unix.go): Launching while the launch
// helper holds the launch lock, Exited from a process handle, and every
// other read only counts if the process is alive after it.
func (b *execBackend) Inspect(ctx context.Context, l supervisor.Launch) (supervisor.Process, error) {
	if err := ctx.Err(); err != nil {
		return supervisor.Process{}, err
	}
	base := b.base(l)
	record, ok, err := readRecord(base)
	if err != nil {
		return supervisor.Process{}, err
	}
	if !ok {
		// Never launched, or the helper ended before it recorded itself
		// (Start returns only once it has recorded or ended, and then the
		// exit is written).
		exit, _ := readExit(base)
		return supervisor.Process{Exit: exit}, nil
	}
	spec := procobs.Spec{PID: record.PID, Start: record.Identity, Boot: record.BootID, LaunchLock: base + ".lock",
		Image: acceptImage(l.Binary.SHA256), Exit: b.exitStatus(base, l.Nonce)}
	if record.BootID == "" {
		// A record from before boot ids were recorded: only the environment
		// tells a process that took the same pid and start time after a
		// reboot from the launch's.
		spec.Env = launchEnv(l)
	}
	obs, err := procobs.Observe(ctx, spec)
	return toProcess(obs, err, record.Since)
}

// exitRecordWait bounds how long Inspect waits for this supervisor's exit
// recorder to write the status of a launch it found exited.
const exitRecordWait = 5 * time.Second

// exitStatus is the status of the launch at base once it has exited. When
// this supervisor started it, its exit recorder reaps it and only then
// writes the status: wait for that, so an exit is never reported without
// its status (an on-failure program that exited 0 would be restarted). For
// a launch an earlier supervisor started, the status is what that one
// recorded, or unknown.
func (b *execBackend) exitStatus(base, nonce string) func(context.Context) (*procobs.Exit, error) {
	return func(ctx context.Context) (*procobs.Exit, error) {
		b.mu.Lock()
		done := b.waiters[nonce]
		b.mu.Unlock()
		if done != nil {
			t := time.NewTimer(exitRecordWait)
			defer t.Stop()
			select {
			case <-done:
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-t.C:
				return nil, errors.New("the launch exited and its status is not recorded yet")
			}
		}
		exit, err := readExit(base)
		if exit == nil || err != nil {
			return nil, nil
		}
		return &procobs.Exit{Code: exit.Code, Signal: exit.Signal, At: exit.At}, nil
	}
}

func readRecord(base string) (processRecord, bool, error) {
	var record processRecord
	raw, err := os.ReadFile(base + ".pid")
	if errors.Is(err, os.ErrNotExist) {
		return record, false, nil
	}
	if err != nil {
		return record, false, err
	}
	if err := json.Unmarshal(raw, &record); err != nil {
		return record, false, err
	}
	if record.PID <= 1 {
		return record, false, errors.New("invalid recorded pid")
	}
	return record, true, nil
}

func readExit(base string) (*supervisor.Exit, error) {
	raw, err := os.ReadFile(base + ".exit")
	if err != nil {
		return nil, err
	}
	var exit supervisor.Exit
	if err := json.Unmarshal(raw, &exit); err != nil {
		return nil, err
	}
	return &exit, nil
}

// openRecord opens a handle on the recorded process of the launch at base.
// procobs.ErrGone says it has exited (or the record is from an earlier
// boot).
func openRecord(base string) (*procobs.Handle, error) {
	record, ok, err := readRecord(base)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, procobs.ErrGone
	}
	if record.BootID != "" {
		if boot, err := procobs.BootID(); err == nil && boot != record.BootID {
			return nil, procobs.ErrGone
		}
	}
	return procobs.Open(record.PID, record.Identity)
}

// Stop ends the process of l, after grace for it to exit on its own.
func (b *execBackend) Stop(ctx context.Context, l supervisor.Launch, grace time.Duration) error {
	if !supervisor.ValidNonce(l.Nonce) {
		return nil
	}
	base := b.base(l)
	if err := os.MkdirAll(b.dir, 0o700); err != nil {
		return err
	}
	b.sweep()
	b.mu.Lock()
	_, inFlight := b.waiters[l.Nonce]
	b.mu.Unlock()
	if !inFlight && !exists(base+".pid") && !exists(base+".exit") && !exists(base+".lock") && !exists(base+".stop") {
		// Nothing ever launched under this nonce.
		return nil
	}
	wait, cancel := context.WithTimeout(ctx, stopWait(grace))
	defer cancel()
	lock, err := processLock(wait, base)
	if err != nil {
		return err
	}
	b.mu.Lock()
	at, known := b.stopAt[l.Nonce]
	if !known {
		at = b.born
	}
	b.mu.Unlock()
	stale := time.Since(at) > helperWindow
	if !exists(base + ".stop") {
		err = fsutil.WriteAtomic(base+".stop", nil, 0o600)
		b.mu.Lock()
		b.stopAt[l.Nonce] = time.Now()
		b.mu.Unlock()
		stale = false
	}
	lock.Close()
	if err != nil {
		return err
	}
	proc, err := b.inspectToStop(wait, l)
	if err != nil {
		return err
	}
	if !proc.Running {
		return b.finishStop(wait, base, l, stale, time.Now().Add(grace))
	}
	// The launch's process leads its own process group, and the whole
	// group is signalled. A process that left that group (setsid or
	// setpgid) is found through the process tree while its parent lives:
	// every descendant of the leader is remembered by pid and start time,
	// signalled alone through its handle, and waited for after the leader
	// has gone. What is left in the launch's group at the end is ended by
	// finishStop, which checks each one.
	tracked := newTracker(base, b.logf)
	defer tracked.close()
	tracked.scan()
	signal := func(sig syscall.Signal) error {
		h, err := openRecord(base)
		leads := false
		switch {
		case errors.Is(err, procobs.ErrGone):
		case err != nil:
			return err
		default:
			defer h.Close()
			leads = true
			if sig == syscall.SIGKILL {
				// The record-logs helper is spared: it ends at the end of the
				// pipe, once the writers are gone (see stopOrphanGroup).
				if record, ok, err := readRecord(base); err == nil && ok {
					if err := killGroup(record, b.afterFreeze); err != nil {
						return fmt.Errorf("pid %d: %w", h.PID(), err)
					}
					break
				}
			}
			if err := h.SignalGroup(sig); err != nil && !errors.Is(err, procobs.ErrGone) {
				return fmt.Errorf("pid %d: %w", h.PID(), err)
			}
		}
		tracked.signal(sig, leads)
		return nil
	}
	if grace > 0 {
		_ = signal(syscall.SIGTERM)
	}
	deadline := time.Now().Add(grace)
	lastScan := time.Now()
	for proc.Running || tracked.alive() {
		if !time.Now().Before(deadline) {
			if err := signal(syscall.SIGKILL); err != nil {
				return err
			}
		}
		select {
		case <-wait.Done():
			return wait.Err()
		case <-time.After(15 * time.Millisecond):
		}
		proc, err = b.inspectToStop(wait, l)
		if err != nil {
			return err
		}
		if time.Since(lastScan) >= scanEvery {
			tracked.scan()
			lastScan = time.Now()
		}
	}
	return b.finishStop(wait, base, l, stale, deadline)
}

// scanEvery is how often a stop looks for new descendants of the launch's
// process while it waits for it to end.
const scanEvery = 100 * time.Millisecond

// tracker remembers the descendants of a launch's process, each by a handle
// that never refers to another process, so a stop can end the ones that left
// its process group. Where the platform cannot list a process tree it
// remembers none.
type tracker struct {
	base    string
	members map[int]*procobs.Handle
	// dropped are the members that cannot be signalled (a child that changed
	// uid, say): they are no longer waited for, and not taken up again.
	dropped map[int]string
	logf    func(format string, args ...any)
}

func newTracker(base string, logf func(string, ...any)) *tracker {
	return &tracker{base: base, members: map[int]*procobs.Handle{}, dropped: map[int]string{}, logf: logf}
}

// scan adds the descendants of the launch's process and of each remembered
// one, so a child that left the group and forked after the launch's process
// ended is found too. A listing is only the launch's while its root is the
// process meant: the root's handle is held across the listing, and a listing
// made after the root exited is dropped. The record-logs helper is not
// remembered: a stop ends it last (drainHelper).
func (t *tracker) scan() {
	var helper *procobs.Handle
	if record, ok, _ := readRecord(t.base); ok && record.HelperPID != 0 {
		if h, err := procobs.Open(record.HelperPID, record.HelperIdentity); err == nil {
			helper = h
			defer h.Close()
		}
	}
	roots := make([]*procobs.Handle, 0, len(t.members)+1)
	for _, h := range t.members {
		roots = append(roots, h)
	}
	if leader, err := openRecord(t.base); err == nil {
		defer leader.Close()
		roots = append(roots, leader)
	}
	// The process table is read once for every root. A root is proven to be
	// the process meant only after the read, so what it yielded is dropped
	// when it exited meanwhile.
	tree, err := procobs.Tree()
	if err != nil {
		return
	}
	for _, root := range roots {
		found := tree.Below(root.PID())
		if root.Exited() {
			continue
		}
		for _, m := range found {
			if t.members[m.PID] != nil || (t.dropped[m.PID] != "" && t.dropped[m.PID] == m.Start) {
				continue
			}
			if helper != nil && m.PID == helper.PID() && m.Start == helper.Start() {
				continue
			}
			if h, err := procobs.Open(m.PID, m.Start); err == nil {
				t.members[m.PID] = h
			}
		}
	}
}

// alive reports whether a remembered process still runs.
func (t *tracker) alive() bool {
	for _, h := range t.members {
		if !h.Exited() {
			return true
		}
	}
	return false
}

// signal sends sig to each remembered process that is alive. When the
// launch's group was signalled (leads), the ones still in it were reached
// already and are skipped, so a program is not sent a stop signal twice. One
// that may not be signalled is dropped, so a stop does not wait for it. A
// SIGKILL freezes them all first, and keeps freezing what a fresh look finds
// until a look finds nothing new (a few times at most), then kills every one.
func (t *tracker) signal(sig syscall.Signal, leads bool) {
	if sig == syscall.SIGKILL {
		// Freeze the members, so none forks while they are killed one by
		// one. A child forked just before the freeze is found by the next
		// look and frozen in turn, so none is killed while it can still fork.
		for range freezeRounds {
			t.send(syscall.SIGSTOP, leads)
			n := len(t.members)
			t.scan()
			if len(t.members) == n {
				break
			}
		}
	}
	t.send(sig, leads)
}

// freezeRounds bounds the freeze and look of a final kill: a program forking
// faster than it can be looked at still ends, with its last children maybe
// reparented away.
const freezeRounds = 5

// send signals each remembered process, as signal describes.
func (t *tracker) send(sig syscall.Signal, leads bool) {
	record, ok, err := readRecord(t.base)
	for pid, h := range t.members {
		if leads && err == nil && ok {
			if g, err := syscall.Getpgid(pid); err == nil && g == record.PID {
				continue
			}
		}
		if err := h.Signal(sig); errors.Is(err, syscall.EPERM) {
			t.dropped[pid] = h.Start()
			h.Close()
			delete(t.members, pid)
			if t.logf != nil {
				t.logf("stop: pid %d of the launch cannot be signalled (%v), not waiting for it", pid, err)
			}
		}
	}
}

func (t *tracker) close() {
	for _, h := range t.members {
		h.Close()
	}
}

// stopWait bounds a stop: grace for the process to end on its own, then
// 5 seconds to kill it and remove the records. The sum saturates instead of
// overflowing into a negative timeout.
func stopWait(grace time.Duration) time.Duration {
	const extra = 5 * time.Second
	if grace > math.MaxInt64-extra {
		return math.MaxInt64
	}
	return grace + extra
}

// inspectToStop is Inspect for Stop: a process of the launch that runs
// another image than its binary, or whose image cannot be read, is running,
// to be ended like any other.
func (b *execBackend) inspectToStop(ctx context.Context, l supervisor.Launch) (supervisor.Process, error) {
	proc, err := b.Inspect(ctx, l)
	if (errors.Is(err, supervisor.ErrImageMismatch) || errors.Is(err, supervisor.ErrUnverifiable)) && proc.PID > 1 {
		return supervisor.Process{PID: proc.PID, Since: proc.Since, Running: true}, nil
	}
	return proc, err
}

// finishStop ends any orphaned group (see stopOrphanGroup) and then deletes the launch records.
// The records stay when the helper may still be about to start (no .pid
// yet and the .stop is fresh), because .stop is what retires it.
func (b *execBackend) finishStop(ctx context.Context, base string, l supervisor.Launch, stale bool, until time.Time) error {
	if err := b.stopOrphanGroup(ctx, base, l, until); err != nil {
		return err
	}
	b.mu.Lock()
	done := b.waiters[l.Nonce]
	b.mu.Unlock()
	if done != nil {
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	lock, err := processLock(ctx, base)
	if err != nil {
		return err
	}
	defer lock.Close()
	if _, err := os.Stat(base + ".pid"); errors.Is(err, os.ErrNotExist) && !stale {
		if _, err := os.Stat(base + ".exit"); errors.Is(err, os.ErrNotExist) {
			return nil
		}
	}
	b.mu.Lock()
	delete(b.stopAt, l.Nonce)
	b.mu.Unlock()
	for _, ext := range []string{".pid", ".exit", ".stop", ".lock"} {
		if err := os.Remove(base + ext); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

func exists(path string) bool {
	_, err := os.Lstat(path)
	return err == nil
}

// sweep removes .stop and .lock pairs that earlier supervisors left for
// launches that never recorded a process, once no helper can still be pending.
func (b *execBackend) sweep() {
	b.mu.Lock()
	if b.swept || time.Since(b.born) <= helperWindow {
		b.mu.Unlock()
		return
	}
	b.swept = true
	b.mu.Unlock()
	entries, err := os.ReadDir(b.dir)
	if err != nil {
		return
	}
	for _, e := range entries {
		nonce, ok := strings.CutSuffix(e.Name(), ".stop")
		if !ok {
			continue
		}
		b.mu.Lock()
		_, inFlight := b.waiters[nonce]
		b.mu.Unlock()
		base := filepath.Join(b.dir, nonce)
		if inFlight || exists(base+".pid") || exists(base+".exit") {
			continue
		}
		_ = os.Remove(base + ".stop")
		_ = os.Remove(base + ".lock")
	}
}

// stopOrphanGroup ends what is left of the launch's process group once its
// leader has exited. A member that holds the launch's environment (the
// program's children, and the record-logs helper, which keeps the launch's
// markers) proves the group is still the launch's. The group is sent
// SIGTERM, given until the time `until` to drain (the helper ends at the
// end of its pipe once the writers are gone, after the last log lines), and
// then killed, any writer that cleared its environment with it. The helper
// is killed last (drainHelper), after a moment to record what is in the pipe.
func (b *execBackend) stopOrphanGroup(ctx context.Context, base string, l supervisor.Launch, until time.Time) error {
	record, ok, err := readRecord(base)
	if err != nil || !ok {
		return err
	}
	proven := func() (bool, error) {
		pids, err := procobs.GroupMembers(record.PID)
		if err != nil {
			return false, err
		}
		for _, pid := range pids {
			h, err := procobs.Open(pid, "")
			if err != nil {
				continue
			}
			ours, err := h.HasEnv(launchEnv(l))
			if err == nil && !ours {
				// The record-logs helper holds its own marker, not the token.
				ours, err = h.HasEnv(helperEnv(l))
			}
			h.Close()
			if err == nil && ours {
				// The group has a member, so its id cannot have been taken.
				return true, nil
			}
		}
		return false, nil
	}
	termed := false
	for {
		ours, err := proven()
		if err != nil || !ours {
			return err
		}
		if !time.Now().Before(until) {
			if err := killGroup(record, b.afterFreeze); err != nil {
				return err
			}
			return drainHelper(ctx, record)
		}
		if !termed {
			termed = true
			if err := syscall.Kill(-record.PID, syscall.SIGTERM); err != nil && !errors.Is(err, syscall.ESRCH) {
				return err
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(15 * time.Millisecond):
		}
	}
}

// helperDrain is how long a stop gives the record-logs helper, once the
// writers are killed, to read what is left in the pipe and end.
const helperDrain = time.Second

// killGroup sends SIGKILL to the launch's process group, the record-logs
// helper excepted when the record names it (drainHelper ends it). Killing
// the members one by one is not atomic against fork: a member that forks
// meanwhile leaves a child nobody has listed. So the whole group is frozen
// first with one SIGSTOP (a stopped process forks no more, and still takes
// SIGKILL), every member but the helper is killed through a handle after its
// group is checked again, so a pid taken by another process meanwhile is not
// hit, and the helper is then resumed. The helper is never left stopped:
// not by an error, either. Members that cannot be signalled are skipped.
// afterFreeze, when not nil, is called once the group is frozen (a test seam).
func killGroup(record processRecord, afterFreeze func()) error {
	if record.HelperPID == 0 {
		if err := syscall.Kill(-record.PID, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
			return err
		}
		return nil
	}
	helper, err := procobs.Open(record.HelperPID, record.HelperIdentity)
	if err != nil {
		// The helper is gone: nothing to spare.
		if err := syscall.Kill(-record.PID, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
			return err
		}
		return nil
	}
	defer helper.Close()
	// The helper is the launch's, proven by its identity: while it is in the
	// group, the group is the launch's and its id has not been taken.
	if g, err := syscall.Getpgid(helper.PID()); err != nil || g != record.PID {
		return killMembers(record, helper)
	}
	if err := syscall.Kill(-record.PID, syscall.SIGSTOP); err != nil {
		if errors.Is(err, syscall.ESRCH) {
			return nil
		}
		// Some members may be stopped by now: let them all go on.
		_ = syscall.Kill(-record.PID, syscall.SIGCONT)
		return err
	}
	if afterFreeze != nil {
		afterFreeze()
	}
	err = killMembers(record, helper)
	// The helper's membership proved the group is the launch's, so the group
	// goes on whatever happened above: the helper, and any member that
	// survived or was stopped without being reached, must not stay frozen.
	if cerr := syscall.Kill(-record.PID, syscall.SIGCONT); cerr != nil && !errors.Is(cerr, syscall.ESRCH) && err == nil {
		err = cerr
	}
	return err
}

// killMembers sends SIGKILL to each member of the group but the helper.
// The group is listed again, up to five times, while a pass found a member
// still running to kill, for a member forked before the group was frozen.
// A member that has exited already (a zombie, or a kill still in flight)
// does not count, so the loop ends once only those are left.
func killMembers(record processRecord, helper *procobs.Handle) error {
	for range 5 {
		pids, err := procobs.GroupMembers(record.PID)
		if err != nil {
			return err
		}
		left := false
		for _, pid := range pids {
			if pid == helper.PID() {
				continue
			}
			h, err := procobs.Open(pid, "")
			if err != nil {
				continue
			}
			if h.Exited() {
				h.Close()
				continue
			}
			if g, err := syscall.Getpgid(pid); err == nil && g == record.PID {
				left = true
				if err := h.Signal(syscall.SIGKILL); err != nil && !errors.Is(err, procobs.ErrGone) && !errors.Is(err, syscall.EPERM) {
					h.Close()
					return err
				}
			}
			h.Close()
		}
		if !left {
			return nil
		}
	}
	return nil
}

// drainHelper gives the record-logs helper up to helperDrain to reach the
// end of its pipe, then kills it.
func drainHelper(ctx context.Context, record processRecord) error {
	if record.HelperPID == 0 {
		return nil
	}
	h, err := procobs.Open(record.HelperPID, record.HelperIdentity)
	if err != nil {
		return nil
	}
	defer h.Close()
	end := time.Now().Add(helperDrain)
	for !h.Exited() && time.Now().Before(end) {
		select {
		case <-ctx.Done():
			// A cancelled stop still ends the helper.
			_ = h.Signal(syscall.SIGKILL)
			return ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
	if err := h.Signal(syscall.SIGKILL); err != nil && !errors.Is(err, procobs.ErrGone) {
		return err
	}
	return nil
}
