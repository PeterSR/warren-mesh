package supervisor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
)

// Config configures Run: the programs and the self-update windows.
type Config struct {
	ProgramConfig
	// Durations default to the contract limits. Tests may supply shorter
	// durations to drive the real state machine.
	ReadyWindow, ConfirmWindow, Probation, CheckTimeout time.Duration
	// ProbeFailures is the number of consecutive failed probes (timeouts
	// and heartbeat gaps included) that fail a candidate in the ready and
	// probation phases. Default 3.
	ProbeFailures int
	Now           func() time.Time
	// PromotionFault can stop a test supervisor on either side of the
	// durable seed promotion. Production plugins leave it nil.
	PromotionFault func(point string) error
}

type runner struct {
	cfg           Config
	p             *programs
	mu            sync.Mutex
	rollbackMu    sync.Mutex
	seed          Seed
	err           error
	halt          context.CancelFunc
	haltRequested atomic.Bool

	// Only the reconcile loop touches these.
	restarts    int
	retryAt     time.Time
	upSince     time.Time
	probeFailed int
	// stopped remembers launches Recovery already stopped, so the loop does
	// not stop (and leave records for) the same nonce every tick.
	stopped map[string]bool
}

func (r *runner) stopOnce(ctx context.Context, l Launch, grace time.Duration) error {
	if r.stopped[l.Nonce] {
		return nil
	}
	if err := r.cfg.Backend.Stop(ctx, l, grace); err != nil {
		return err
	}
	if r.stopped == nil {
		r.stopped = map[string]bool{}
	}
	r.stopped[l.Nonce] = true
	return nil
}

// stableRun is how long Warren must stay up before its restart backoff resets.
const stableRun = 30 * time.Second

// relaunchGate reports whether a dead Warren may be relaunched now. While it
// returns false the loop only idles, so stop and halt stay responsive.
func (r *runner) relaunchGate(now time.Time) bool {
	r.upSince = time.Time{}
	return !now.Before(r.retryAt)
}

// relaunched records a relaunch and schedules the earliest next one.
func (r *runner) relaunched(now time.Time) {
	r.restarts++
	r.retryAt = now.Add(min(30*time.Second, 150*time.Millisecond<<min(r.restarts-1, 8)))
}

// stillUp notes a live Warren and forgives past restarts after a stable run.
func (r *runner) stillUp(now time.Time) {
	if r.upSince.IsZero() {
		r.upSince = now
	} else if now.Sub(r.upSince) >= stableRun {
		r.restarts = 0
	}
}

// Run is a supervisor for an installed seed: it starts Warren from the
// seed, runs the desired Programs, serves lifecycle.sock and carries
// out self-update attempts and manual rollbacks with their deadlines,
// resuming any attempt the seed records. It returns when ctx ends.
func Run(ctx context.Context, cfg Config) error {
	seed := cfg.Seed
	if err := seed.Validate(); err != nil {
		return err
	}
	if err := seed.Supervisor.Verify(); err != nil {
		return err
	}
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.ReadyWindow == 0 {
		cfg.ReadyWindow = 10 * time.Minute
	}
	if cfg.ConfirmWindow == 0 {
		cfg.ConfirmWindow = 120 * time.Second
	}
	if cfg.Probation == 0 {
		cfg.Probation = 5 * time.Minute
	}
	if cfg.ProbeFailures == 0 {
		cfg.ProbeFailures = 3
	}
	if cfg.CheckTimeout == 0 {
		cfg.CheckTimeout = 2 * time.Minute
	}
	if err := fsutil.MkdirPrivateRuntime(seed.RuntimeDir); err != nil {
		return err
	}
	// Install and uninstall hold the lock only while they hand over the
	// seed or stop the programs, and a supervisor that is exiting holds it
	// until it is gone: a boot entry that starts this one meanwhile waits
	// for them instead of failing.
	lock, err := waitLockFile(ctx, filepath.Join(seed.StateDir, "supervisor.lock"))
	if err != nil {
		return err
	}
	defer lock.Close()
	// Reload after locking. Install and uninstall use the same lock when
	// changing a boot entry or handing over the seed.
	seed, err = ReadSeed(SeedPath(seed.StateDir))
	if err != nil {
		return err
	}
	if cfg.Seed.Token != seed.Token || cfg.Seed.Supervisor != seed.Supervisor || cfg.Seed.RuntimeDir != seed.RuntimeDir {
		return errors.New("seed changed before supervisor startup")
	}
	cfg.Seed = seed
	if err := cleanPins(seed); err != nil {
		return err
	}
	if cfg.ProgramConfig.Now == nil {
		cfg.ProgramConfig.Now = cfg.Now
	}
	p, err := openPrograms(cfg.ProgramConfig)
	if err != nil {
		return err
	}
	r := &runner{cfg: cfg, seed: seed, p: p}
	socket := filepath.Join(seed.RuntimeDir, "lifecycle.sock")
	if err := checkSocket(socket); err != nil {
		return err
	}
	ln, err := fsutil.ListenUnixMode(socket, 0o600)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	r.halt = cancel
	srv := &http.Server{Handler: r.routes(), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second,
		BaseContext: func(net.Listener) context.Context { return ctx }}
	defer srv.Close()
	exits := make(chan error, 2)
	go func() { exits <- srv.Serve(ln) }()
	pc := make(chan error, 1)
	go func() { pc <- p.run(ctx) }()
	t := time.NewTicker(150 * time.Millisecond)
	defer t.Stop()
	var runErr error
run:
	for {
		r.mu.Lock()
		runErr = r.err
		r.mu.Unlock()
		if runErr != nil {
			break
		}
		if err := r.step(ctx); err != nil && ctx.Err() == nil {
			cfg.Log.Warn("supervisor reconcile", "err", err)
		}
		select {
		case <-ctx.Done():
			break run
		case runErr = <-exits:
			break run
		case runErr = <-pc:
			cancel()
			return runErr
		case <-t.C:
		}
	}
	cancel()
	<-pc
	if r.haltRequested.Load() {
		stop, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		s := r.current()
		return errors.Join(runErr, cfg.Backend.Stop(stop, launchFor(s), 20*time.Second), p.stop(stop))
	}
	// Processes are left available for adoption after an ordinary exit.
	// Uninstall explicitly quiesces them after removing the boot entry.
	return runErr
}

// lockWait bounds how long waitLockFile waits for another holder.
const lockWait = 25 * time.Second

// waitLockFile takes the lock at path, waiting up to lockWait while another
// holder has it (see fsutil.LockFile). It returns an error that satisfies
// errors.Is(err, fsutil.ErrLocked) if the holder keeps it, and the context's
// error if ctx ends first.
func waitLockFile(ctx context.Context, path string) (*os.File, error) {
	wait, cancel := context.WithTimeout(ctx, lockWait)
	defer cancel()
	f, err := fsutil.LockFile(wait, path)
	if err != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return f, err
}

// checkSocket refuses a path that holds something other than a socket, which
// listening there would replace.
func checkSocket(path string) error {
	fi, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if fi.Mode()&os.ModeSocket == 0 {
		return fmt.Errorf("%s is not a socket", path)
	}
	return nil
}

func (r *runner) save(seed Seed) error {
	if err := WriteSeed(seed); err != nil {
		// A directory sync error may follow rename. Do no more actions
		// against this copy of the seed; a new supervisor will reload it.
		r.err = err
		return err
	}
	r.seed = seed
	return nil
}

func (r *runner) current() Seed {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.seed
}

func (r *runner) change(expect Seed, edit func(*Seed)) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err != nil {
		return r.err
	}
	if r.haltRequested.Load() {
		return errors.New("supervisor is stopping")
	}
	if r.seed.Attempt != expect.Attempt || r.seed.Warren != expect.Warren || r.seed.Settled != expect.Settled {
		return errors.New("supervisor phase changed")
	}
	if a := expect.Attempt; a != nil {
		copy := *a
		expect.Attempt = &copy
	}
	edit(&expect)
	return r.save(expect)
}

func coreLaunch(s Seed, b Binary, nonce string, a *Attempt) Launch {
	env := map[string]string{
		"WARREN_SEED":            SeedPath(s.StateDir),
		"WARREN_PROGRAM_DIR":     filepath.Join(s.RuntimeDir, "programs", "warren"),
		"WARREN_INSTANCE":        "i1",
		"WARREN_SUPERVISOR_SOCK": filepath.Join(s.RuntimeDir, "supervisor.sock"),
	}
	if a != nil && (a.Phase == PhaseRecovery || a.Phase == PhaseRollback) && a.Snapshot != "" {
		env["WARREN_RESTORE"] = a.Snapshot
	}
	return Launch{Binary: b, Mesh: s.Mesh, Program: "warren", Instance: "i1", Nonce: nonce,
		Args: slices.Clone(WarrenRunArgs), Env: env, Log: LogPath(s.StateDir, "warren", "i1")}
}

func launchFor(s Seed) Launch {
	b, nonce := s.Warren.Current, s.Warren.Launch
	a := s.Attempt
	if a != nil {
		switch a.Phase {
		case PhaseChecked, PhaseMigrating, PhaseReady, PhaseProbation:
			if a.Launched {
				b, nonce = a.New, a.Nonce
			}
		case PhaseRollback:
			b, nonce = a.New, a.Nonce
		}
	}
	return coreLaunch(s, b, nonce, a)
}

func (r *runner) call(ctx context.Context, launch, action string, ev Event) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	c, hello, err := r.cfg.ProgramConfig.connect(ctx)
	if err != nil {
		return err
	}
	defer c.Close()
	if !Authorized(launch, hello.Launch) {
		return errors.New("Warren launch mismatch")
	}
	return c.Do(ctx, http.MethodPost, action, ev, nil)
}

// CheckCopyPath is where the database copy for the upgrade check of the
// attempt with the digest lives in a mesh's state directory, or "" for an
// invalid digest.
func CheckCopyPath(state, digest string) string {
	if !ValidDigest(digest) {
		return ""
	}
	return filepath.Join(state, ".check-"+digest[7:]+".db")
}

// The commands of the warren binary a supervisor runs: how it is started, how
// a candidate is checked before an upgrade and how the running one reports
// its journal format. A test of the command line (cmd/warren) pins them, so
// a rename of a command cannot leave the supervisor calling one that is gone.
var (
	WarrenRunArgs          = []string{"node", "run"}
	WarrenCheckUpgradeArgs = []string{"node", "check-upgrade"}
	WarrenJournalInfoArgs  = []string{"node", "journal-info"}
)

func (r *runner) check(ctx context.Context, b Binary, db, journal string, readonly bool) error {
	if err := b.Verify(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, r.cfg.CheckTimeout)
	defer cancel()
	args := append(slices.Clone(WarrenCheckUpgradeArgs), "--db", db, "--journal", journal)
	if readonly {
		args = append(args, "--read-only")
	} else {
		// The candidate must not write a journal the current binary cannot
		// replay after a rollback. Without the old binary's answer the
		// check cannot be made, so the attempt does not proceed.
		info, err := r.oldJournalInfo(ctx)
		if err != nil {
			return fmt.Errorf("journal compatibility is unknown: %w", err)
		}
		args = append(args, "--old-journal", info)
	}
	cmd := exec.CommandContext(ctx, b.Path, args...)
	// Release inherited handles even if a candidate leaves subprocesses
	// behind. Check output goes to a regular file, never a pipe.
	log, err := openLog(LogPath(r.cfg.Seed.StateDir, "warren", "check"))
	if err != nil {
		return err
	}
	defer log.Close()
	cmd.Stdout, cmd.Stderr = log, log
	cmd.Env = checkEnvironment()
	return cmd.Run()
}

// oldJournalInfo asks the binary being replaced which journal it writes.
func (r *runner) oldJournalInfo(ctx context.Context) (string, error) {
	old := r.current().Warren.Current
	if err := old.Verify(); err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, old.Path, WarrenJournalInfoArgs...)
	cmd.Env = checkEnvironment()
	out, err := cmd.Output()
	if err != nil {
		return "", err
	}
	if !json.Valid(out) {
		return "", errors.New("journal-info printed invalid JSON")
	}
	return strings.TrimSpace(string(out)), nil
}

func checkEnvironment() []string {
	var env []string
	for _, name := range []string{"PATH", "HOME", "USERPROFILE", "SystemRoot", "TEMP", "TMP", "TMPDIR", "GOTMPDIR"} {
		if value, ok := os.LookupEnv(name); ok {
			env = append(env, name+"="+value)
		}
	}
	return env
}

func expired(now, since, deadline time.Time) bool {
	return deadline.IsZero() || now.Before(since) || !now.Before(deadline)
}

func (r *runner) step(ctx context.Context) error {
	s := r.current()
	a := s.Attempt
	now := r.cfg.Now()
	if a == nil {
		if s.Warren.Launch == "" {
			if err := r.change(s, func(s *Seed) { s.Warren.Launch = Nonce() }); err != nil {
				return err
			}
			return r.cfg.Backend.Start(ctx, launchFor(r.current()))
		}
		l := launchFor(s)
		proc, err := r.cfg.Backend.Inspect(ctx, l)
		if err != nil {
			return err
		}
		if !proc.Running {
			if !r.relaunchGate(now) {
				return nil
			}
			exit := "unknown"
			if e := proc.Exit; e != nil && e.Code != nil {
				exit = fmt.Sprintf("code %d", *e.Code)
			} else if e != nil && e.Signal != "" {
				exit = "signal " + e.Signal
			}
			r.cfg.Log.Warn("Warren is not running; relaunching it", "launch", l.Nonce, "exit", exit)
			if err := r.cfg.Backend.Stop(ctx, l, 0); err != nil {
				return err
			}
			// A stable binary can be restarted, but every launch gets a
			// new nonce. A crash before Start leaves a harmless unused nonce.
			if err := r.change(s, func(s *Seed) { s.Warren.Launch = Nonce() }); err != nil {
				return err
			}
			r.relaunched(now)
			return r.cfg.Backend.Start(ctx, launchFor(r.current()))
		}
		r.stillUp(now)
		if s.Settled != nil {
			ev := *s.Settled
			if err := r.call(ctx, l.Nonce, "settled", ev); err != nil {
				return err
			}
			return r.change(s, func(s *Seed) { s.Settled = nil })
		}
		return nil
	}
	switch a.Phase {
	case PhaseIntent:
		copy := CheckCopyPath(s.StateDir, a.Digest)
		// The daemon creates both the copy and the matching journal while
		// holding the store mutex. Discard leftovers from interrupted checks.
		err := r.call(ctx, s.Warren.Launch, "copy", Event{Digest: a.Digest, Phase: PhaseIntent})
		if err == nil {
			err = r.check(ctx, a.New, copy, copy+".journal", false)
		}
		_ = os.Remove(copy)
		_ = os.Remove(copy + ".journal")
		if err != nil {
			// A supervisor shutdown interrupts the check; it did not fail.
			// The phase resumes from the seed on the next start.
			if ctx.Err() != nil {
				return ctx.Err()
			}
			r.cfg.Log.Warn("upgrade check failed", "err", err)
			return r.change(s, func(s *Seed) {
				s.Settled = &Event{Digest: a.Digest, Phase: "failed"}
				s.Attempt = nil
			})
		}
		return r.change(s, func(s *Seed) {
			s.Attempt.Phase = PhaseChecked
			s.Attempt.CheckedAt = r.cfg.Now()
			s.Attempt.ReadyDeadline = s.Attempt.CheckedAt.Add(r.cfg.ReadyWindow)
		})
	case PhaseRecovery:
		if err := r.stopOnce(ctx, coreLaunch(s, a.Old, a.OldNonce, nil), 0); err != nil {
			return err
		}
		if a.Launched {
			if err := r.stopOnce(ctx, coreLaunch(s, a.New, a.Nonce, nil), 0); err != nil {
				return err
			}
		}
		return r.ensureRecovery(ctx, s)
	case PhaseRollback:
		old := coreLaunch(s, a.Old, s.Warren.Launch, nil)
		if err := r.stopOnce(ctx, old, 20*time.Second); err != nil {
			return err
		}
		return r.ensureRecovery(ctx, s)
	default:
		if a.Phase == PhaseChecked || a.Phase == PhaseMigrating {
			if expired(now, a.CheckedAt, a.ReadyDeadline) {
				return r.fail(s, "the candidate was not ready before its ready deadline")
			}
		} else if now.Before(a.ReadyAt) || (!a.Confirmed && expired(now, a.ReadyAt, a.ConfirmDeadline)) {
			return r.fail(s, "the candidate was not confirmed before its confirm deadline")
		}
	}
	if a.Phase == PhaseChecked && !a.Launched {
		old := coreLaunch(s, a.Old, s.Warren.Launch, nil)
		drain, cancel := context.WithTimeout(ctx, max(0, min(5*time.Second, a.ReadyDeadline.Sub(r.cfg.Now()))))
		_ = r.call(drain, old.Nonce, "drain", Event{Digest: a.Digest, Phase: a.Phase})
		cancel()
		stopTime := max(0, min(20*time.Second, a.ReadyDeadline.Sub(r.cfg.Now())))
		if err := r.cfg.Backend.Stop(ctx, old, stopTime); err != nil {
			return err
		}
		if expired(r.cfg.Now(), a.CheckedAt, a.ReadyDeadline) {
			return r.fail(s, "the ready deadline passed while the old Warren stopped")
		}
		if err := r.change(s, func(s *Seed) { s.Attempt.Launched = true }); err != nil {
			return err
		}
		s = r.current()
		if err := r.cfg.Backend.Start(ctx, launchFor(s)); err != nil {
			// A normal supervisor shutdown is not a candidate failure; the
			// phase resumes from the seed on the next start.
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return r.fail(s, "the candidate did not start: "+err.Error())
		}
		return nil
	}
	proc, err := r.cfg.Backend.Inspect(ctx, launchFor(s))
	if err != nil {
		return err
	}
	if !proc.Running {
		return r.fail(s, "the candidate exited")
	}
	if a.Phase == PhaseReady || a.Phase == PhaseProbation {
		probe, cancel := context.WithTimeout(ctx, 2*time.Second)
		err := r.call(probe, a.Nonce, "probe", Event{Digest: a.Digest, Phase: a.Phase})
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			r.probeFailed++
			if r.probeFailed < r.cfg.ProbeFailures {
				r.cfg.Log.Warn("candidate probe failed", "err", err, "consecutive", r.probeFailed)
				return nil
			}
			return r.fail(s, "the candidate stopped responding: "+err.Error())
		}
		r.probeFailed = 0
	}
	if a.Phase == PhaseReady {
		return r.change(s, func(s *Seed) { s.Attempt.Phase = PhaseProbation })
	}
	if a.Phase == PhaseProbation && a.Confirmed && !now.Before(a.ReadyAt.Add(r.cfg.Probation)) {
		if err := r.promotionFault("before"); err != nil {
			return err
		}
		err := r.change(s, func(s *Seed) {
			s.Warren = Warren{Current: a.New, Previous: a.Old, Launch: a.Nonce}
			s.Settled = &Event{Digest: a.Digest, Phase: "promoted", Snapshot: a.Snapshot}
			s.Attempt = nil
		})
		if err != nil {
			return err
		}
		return r.promotionFault("after")
	}
	return nil
}

func (r *runner) promotionFault(point string) error {
	if r.cfg.PromotionFault == nil {
		return nil
	}
	err := r.cfg.PromotionFault(point)
	if err != nil {
		r.mu.Lock()
		r.err = err
		r.mu.Unlock()
	}
	return err
}

// fail ends the attempt and starts the recovery of the old Warren. The
// reason is logged: nothing else records why an attempt was abandoned.
func (r *runner) fail(s Seed, reason string) error {
	r.probeFailed = 0
	r.cfg.Log.Warn("self-update attempt failed", "digest", s.Attempt.Digest, "phase", s.Attempt.Phase, "reason", reason)
	return r.change(s, func(s *Seed) {
		s.Warren.Launch = Nonce()
		s.Attempt.Phase = PhaseRecovery
	})
}

func (r *runner) ensureRecovery(ctx context.Context, s Seed) error {
	l := launchFor(s)
	proc, err := r.cfg.Backend.Inspect(ctx, l)
	if err != nil {
		return err
	}
	if proc.Running {
		r.stillUp(r.cfg.Now())
		return nil
	}
	if !r.relaunchGate(r.cfg.Now()) {
		return nil
	}
	if err := r.cfg.Backend.Stop(ctx, l, 0); err != nil {
		return err
	}
	if err := r.change(s, func(s *Seed) {
		if s.Attempt.Phase == PhaseRollback {
			s.Attempt.Nonce = Nonce()
		} else {
			s.Warren.Launch = Nonce()
		}
	}); err != nil {
		return err
	}
	r.relaunched(r.cfg.Now())
	return r.cfg.Backend.Start(ctx, launchFor(r.current()))
}

// LogPath is the log file of a Program instance in a mesh's state
// directory.
func LogPath(state, program, instance string) string {
	return filepath.Join(state, "logs", program, instance+".log")
}

// ProgramStateDir is the persistent state directory of a Program in a mesh's
// state directory: the value of WARREN_PROGRAM_STATE_DIR. Warren makes it.
func ProgramStateDir(state, program string) string {
	return filepath.Join(state, "programs", program)
}

func openLog(path string) (*os.File, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	return os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
}
