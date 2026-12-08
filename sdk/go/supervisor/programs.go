package supervisor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/grammar"
)

// ProgramConfig is what running the desired set needs: the mesh's seed, the
// Backend that runs processes, and the names and version the supervisor
// reports at the handshake.
type ProgramConfig struct {
	Seed                       Seed
	Backend                    Backend
	Name, Version, BackendName string
	Log                        *slog.Logger
	// Unmanaged serves a manually started Warren outside an installed seed.
	Unmanaged bool
	// Now is the clock of the restart backoff and the replace grace. It
	// defaults to time.Now; tests set it to drive time by hand.
	Now func() time.Time
}

type instance struct {
	Launch     Launch
	Digest     string
	AliveSince time.Time
	RetireAt   time.Time
}

type programState struct {
	Next      uint64
	Current   string
	Processes map[string]*instance
	Digest    string
	LastExit  *Exit
	Restarts  int
	// Failures counts the exits in a row that came before the instance had
	// run for stableRun (as for Warren itself): the restart backoff
	// doubles with it.
	Failures int `json:",omitempty"`
	RetryAt  time.Time
	// Ended are the instances that ended and that Warren has not yet
	// accepted in a status report, oldest first. They are saved, so a
	// restarted supervisor still reports them.
	Ended []endedInstance `json:",omitempty"`
}

// endedInstance is an instance whose process is gone and whose stop, if
// any, completed: what the supervisor reports as ended.
type endedInstance struct {
	Instance, Launch, Digest string
	Exit                     *Exit `json:",omitempty"`
}

// maxEnded bounds a program's unaccepted ended instances. Past it the
// oldest are forgotten; Warren removes their directories at its next start
// instead.
const maxEnded = 64

// restartDelay is the wait before restarting after the failures-th exit in
// a row: 150 ms, doubling up to 30 s.
func restartDelay(failures int) time.Duration {
	return min(30*time.Second, 150*time.Millisecond<<min(max(failures, 1)-1, 8))
}

type programs struct {
	cfg    ProgramConfig
	path   string
	states map[string]*programState
	// refused is Warren's last refusal of each instance's registration
	// ("program/instance"), kept to log a refusal once and to report it.
	refused map[string]string
	// failed is the last backend error of each program, kept to log it
	// once.
	failed map[string]string
	// putWarned is when a refused status report was last logged.
	putWarned time.Time
	// reported is the last status reported for each instance, by program
	// and instance, reported again while the instance cannot be inspected.
	reported map[string]map[string]Status
	// stops are the stops in progress, by launch nonce. A stop with a
	// grace period waits up to the program's stopTimeout for the process to
	// end, so it runs in the background while the pass goes on; stopsWG
	// tracks them.
	stops   map[string]*stopping
	stopsWG sync.WaitGroup
	// stopFailed is the text of the last failed stop of each launch, by
	// nonce, kept while the stop is retried and dropped when the instance
	// ends: a stopping instance reports its own stop error, never another
	// launch's error.
	stopFailed map[string]string
	// pruned is each program's Next when its logs were last pruned: a
	// program has a new log only once it has started a new instance.
	pruned map[string]uint64
	// launched are the launches this supervisor process made, by nonce,
	// with the text of what kept one from starting ("" when Start
	// succeeded). A launch missing here was adopted from an earlier
	// supervisor run, so its exit may have gone unobserved; one present
	// here has no such excuse, and an exit without a status is a failed
	// start.
	launched map[string]string
}

type stopping struct {
	done chan struct{}
	err  error
}

func openPrograms(cfg ProgramConfig) (*programs, error) {
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	p := &programs{cfg: cfg, path: filepath.Join(cfg.Seed.StateDir, "supervisor-programs.json"), states: map[string]*programState{}}
	if raw, err := os.ReadFile(p.path); err == nil {
		if err := json.Unmarshal(raw, &p.states); err != nil {
			return nil, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	return p, nil
}

type programPersistenceError struct{ error }

// backendError is a Backend's error for one program. It concerns that
// program only: it becomes the program's status, and the supervision of
// the others goes on.
type backendError struct{ error }

func (e backendError) Unwrap() error { return e.error }

// maxErrorText bounds the error text of a status.
const maxErrorText = 512

func (p *programs) save() error {
	raw, err := json.Marshal(p.states)
	if err != nil {
		return err
	}
	if err := fsutil.WriteAtomic(p.path, raw, 0o600); err != nil {
		return programPersistenceError{err}
	}
	return nil
}

func (cfg ProgramConfig) connect(ctx context.Context) (*Client, Hello, error) {
	c := NewClient(filepath.Join(cfg.Seed.RuntimeDir, "supervisor.sock"))
	hello, err := c.Handshake(ctx, Handshake{Name: cfg.Name, Version: cfg.Version, Contract: Contract, Backend: cfg.BackendName,
		Features: []string{"instances", "adoption", "self-update"}, Token: cfg.Seed.Token})
	if err == nil && !cfg.Unmanaged && hello.Mesh != cfg.Seed.Mesh {
		err = errors.New("supervisor handshake mesh mismatch")
	}
	if err != nil {
		c.Close()
		return nil, hello, err
	}
	return c, hello, nil
}

// RunPrograms runs the desired set without the self-update state machine:
// it connects to Warren, keeps the Programs running and reports their
// status until ctx ends. Run does this and the self-update phases.
func RunPrograms(ctx context.Context, cfg ProgramConfig) error {
	p, err := openPrograms(cfg)
	if err != nil {
		return err
	}
	return p.run(ctx)
}

func (p *programs) run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	var client *Client
	defer func() {
		if client != nil {
			client.Close()
		}
		// The stops in progress end with ctx.
		cancel()
		p.stopsWG.Wait()
		clear(p.stops)
	}()
	for ctx.Err() == nil {
		if client == nil {
			conn, _, err := p.cfg.connect(ctx)
			if err == nil {
				client = conn
			}
		}
		if client != nil {
			var desired Desired
			err := client.Do(ctx, http.MethodGet, "desired", nil, &desired)
			if err == nil {
				var report StatusReport
				report, err = p.reconcile(ctx, client, desired)
				if err == nil {
					report = batchReport(report)
					err = client.Do(ctx, http.MethodPut, "status", report, nil)
					if err == nil {
						// Warren has the ended instances of this report.
						if err := p.accepted(report); err != nil {
							return err
						}
					} else if ctx.Err() == nil {
						p.warnRefusedReport(err)
					}
				} else if ctx.Err() == nil {
					var persistence programPersistenceError
					if errors.As(err, &persistence) {
						return err
					}
					p.cfg.Log.Warn("reconcile programs", "err", err)
				}
			}
			if err != nil {
				client.Close()
				client = nil
			}
		}
		select {
		case <-ctx.Done():
		case <-time.After(150 * time.Millisecond):
		}
	}
	return nil
}

// The upper bounds of a Program's stopTimeout and replace.grace, which
// Warren enforces when a Program is applied. The supervisor applies them
// too, to whatever it is given.
const (
	maxStopTimeout  = 10 * time.Minute
	maxReplaceGrace = 24 * time.Hour
)

func duration(raw string, fallback, limit time.Duration) time.Duration {
	d, err := time.ParseDuration(raw)
	if err != nil || d < 0 {
		return fallback
	}
	return min(d, limit)
}

func (p *programs) reconcile(ctx context.Context, c *Client, desired Desired) (StatusReport, error) {
	report := StatusReport{Instances: []Status{}}
	wanted := map[string]bool{}
	for _, want := range desired.Programs {
		if !grammar.Label(want.Name) || want.Name == "warren" || wanted[want.Name] || !ValidDigest(want.Digest) {
			return report, errors.New("invalid desired program identity")
		}
		wanted[want.Name] = true
		s := p.states[want.Name]
		if s == nil {
			s = &programState{Processes: map[string]*instance{}}
			p.states[want.Name] = s
		}
		st, err := p.program(ctx, c, want, s)
		if err != nil {
			if !p.programFailed(ctx, want.Name, err) {
				return report, err
			}
			st = p.lastReported(want.Name, s, errorText(err))
			if len(st) == 0 {
				st = []Status{{ID: want.Name, Spec: want.Digest, State: StateFailed, Restarts: s.Restarts, LastExit: s.LastExit,
					Error: errorText(err)}}
			}
		} else {
			p.succeeded(want.Name, s)
			p.remember(want.Name, st)
		}
		report.Instances = append(report.Instances, st...)
		report.Instances = append(report.Instances, p.endedStatus(want.Name, s)...)
	}
	for name, s := range p.states {
		if wanted[name] {
			continue
		}
		// Warren no longer wants the program: its processes are stopped
		// and reported as stopping until they have ended, then as ended.
		pending, err := p.stopAll(ctx, name, s, 20*time.Second)
		report.Instances = append(report.Instances, p.endedStatus(name, s)...)
		if err != nil {
			if !p.programFailed(ctx, name, err) {
				return report, err
			}
			report.Instances = append(report.Instances, p.lastReported(name, s, errorText(err))...)
			continue
		}
		p.succeeded(name, s)
		if pending {
			report.Instances = append(report.Instances, p.lastReported(name, s, "")...)
		} else {
			delete(p.reported, name)
			// Its last logs were of instances still running at its last
			// prune.
			p.prune(name, s, prunedRemoved)
		}
	}
	p.pruneRefused()
	return report, nil
}

// prunedRemoved marks, in pruned, a removed program whose processes have
// all stopped: its logs are pruned once more, then left alone.
const prunedRemoved = ^uint64(0)

// prune prunes the program's logs unless they were last pruned at mark
// (the program's Next, or prunedRemoved).
func (p *programs) prune(name string, s *programState, mark uint64) {
	if n, ok := p.pruned[name]; ok && n == mark {
		return
	}
	if err := pruneLogs(p.cfg.Seed.StateDir, name, s.Processes); err != nil {
		p.cfg.Log.Warn("prune program logs", "program", name, "err", err)
	}
	if p.pruned == nil {
		p.pruned = map[string]uint64{}
	}
	p.pruned[name] = mark
}

// remember keeps the instance statuses of a program's pass.
func (p *programs) remember(name string, report []Status) {
	last := map[string]Status{}
	for _, st := range report {
		if st.Instance != "" {
			last[st.Instance] = st
		}
	}
	if p.reported == nil {
		p.reported = map[string]map[string]Status{}
	}
	p.reported[name] = last
}

// lastReported is the status of each instance of the program that has not
// ended, as lastStatus gives it, with the error text that kept it from
// being inspected. With no text, each keeps the error lastStatus gives it.
func (p *programs) lastReported(name string, s *programState, text string) []Status {
	var out []Status
	for id, inst := range s.Processes {
		st := p.lastStatus(name, id, inst)
		if text != "" {
			st.Error = text
		}
		st.Current = st.Current && id == s.Current
		out = append(out, st)
	}
	slices.SortFunc(out, func(a, b Status) int { return strings.Compare(a.Instance, b.Instance) })
	return out
}

// lastStatus is the status of the program's instance id while it cannot be
// inspected: stopping while a stop of it is in progress, else the status
// last reported for it, or, for an instance this supervisor never reported
// (it restarted), failed. Every instance that has not ended is reported,
// so Warren keeps its directory.
//
// A stop in progress may be the retry of one that failed. The launch's own
// stop error stays its status until the instance ends, so a stopping
// instance carries it rather than dropping it until the retry has
// finished. Another launch's error (a failed start or inspection of the
// program's newer instance) is not its status.
func (p *programs) lastStatus(name, id string, inst *instance) Status {
	st, ok := p.reported[name][id]
	if !ok {
		st = Status{ID: name, Instance: id, Launch: inst.Launch.Nonce, Spec: inst.Digest, State: StateFailed}
	}
	if p.stops[inst.Launch.Nonce] != nil {
		st.State, st.Current, st.Error = StateStopping, false, p.stopFailed[inst.Launch.Nonce]
	}
	return st
}

// instanceEnded is the one place an instance ends: its process is gone and
// any stop of it has completed. The instance leaves the program's
// processes and is reported as ended until Warren has accepted that, so
// Warren removes its instance directory, with its secrets/, which are
// Warren's alone to write and remove. The caller saves.
func (p *programs) instanceEnded(name string, s *programState, id string, exit *Exit) {
	inst := s.Processes[id]
	if inst == nil {
		return
	}
	s.remove(id)
	s.Ended = append(s.Ended, endedInstance{Instance: id, Launch: inst.Launch.Nonce, Digest: inst.Digest, Exit: exit})
	if n := len(s.Ended) - maxEnded; n > 0 {
		for _, e := range s.Ended[:n] {
			p.cfg.Log.Warn("drop an ended instance Warren has not accepted: its directory stays until Warren restarts",
				"program", name, "instance", e.Instance, "launch", e.Launch, "cap", maxEnded)
		}
		s.Ended = slices.Delete(s.Ended, 0, n)
	}
	delete(p.reported[name], id)
	delete(p.refused, name+"/"+id)
	delete(p.launched, inst.Launch.Nonce)
	delete(p.stopFailed, inst.Launch.Nonce)
}

// endedStatus reports the program's ended instances that Warren has not
// accepted yet.
func (p *programs) endedStatus(name string, s *programState) []Status {
	var out []Status
	for _, e := range s.Ended {
		out = append(out, Status{ID: name, Instance: e.Instance, Launch: e.Launch, Spec: e.Digest, State: StateEnded, LastExit: e.Exit})
	}
	return out
}

// putWarnEvery is the least time between two logs of a refused report.
const putWarnEvery = time.Minute

// warnRefusedReport logs a status report that failed to send, whether Warren
// refused it or the connection failed, at most once per putWarnEvery: the loop
// tries again every pass, and a log line each time would hide everything else.
func (p *programs) warnRefusedReport(err error) {
	now := p.cfg.Now()
	if !p.putWarned.IsZero() && now.Sub(p.putWarned) < putWarnEvery {
		return
	}
	p.putWarned = now
	p.cfg.Log.Warn("report status", "err", err)
}

// batchReport is the report with all its live entries and as many ended
// entries as fit under MaxReportEntries, in order; the others are sent in
// later reports (accepted forgets only the ended entries a report carried).
// A crash looping set of programs, each with a full list of ended instances,
// then drains over a few reports instead of being refused for good.
func batchReport(report StatusReport) StatusReport {
	if len(report.Instances) <= MaxReportEntries {
		return report
	}
	live := 0
	for _, st := range report.Instances {
		if st.State != StateEnded {
			live++
		}
	}
	room := max(MaxReportEntries-live, 0)
	out := make([]Status, 0, MaxReportEntries)
	for _, st := range report.Instances {
		if st.State != StateEnded {
			out = append(out, st)
		} else if room > 0 {
			out = append(out, st)
			room--
		}
	}
	return StatusReport{Instances: out}
}

// accepted forgets the ended instances of a report Warren has accepted.
func (p *programs) accepted(report StatusReport) error {
	changed := false
	for _, st := range report.Instances {
		s := p.states[st.ID]
		if st.State != StateEnded || s == nil {
			continue
		}
		n := len(s.Ended)
		s.Ended = slices.DeleteFunc(s.Ended, func(e endedInstance) bool { return e.Instance == st.Instance && e.Launch == st.Launch })
		changed = changed || len(s.Ended) != n
	}
	if !changed {
		return nil
	}
	return p.save()
}

// programFailed reports whether err, from supervising the program name,
// concerns that program only (a Backend's error). Such an error is logged
// once per program and text, and the caller goes on with the others.
// Anything else (a lost connection to Warren, a failed save, the end of
// ctx) is the loop's to handle.
func (p *programs) programFailed(ctx context.Context, name string, err error) bool {
	var be backendError
	if !errors.As(err, &be) || ctx.Err() != nil {
		return false
	}
	text := errorText(err)
	if p.failed == nil {
		p.failed = map[string]string{}
	}
	if p.failed[name] != text {
		p.failed[name] = text
		p.cfg.Log.Warn("supervise program", "program", name, "err", err)
	}
	return true
}

// succeeded forgets the program's last error once a pass has gone through
// with no stop in progress: a failed stop is retried in the background, and
// its error is logged again only if it changes.
func (p *programs) succeeded(name string, s *programState) {
	for _, inst := range s.Processes {
		if p.stops[inst.Launch.Nonce] != nil {
			return
		}
	}
	delete(p.failed, name)
}

func errorText(err error) string {
	text := err.Error()
	if len(text) > maxErrorText {
		text = strings.ToValidUTF8(text[:maxErrorText], "") + "..."
	}
	return text
}

// pruneRefused forgets the refusals of instances that are gone.
func (p *programs) pruneRefused() {
	for key := range p.refused {
		program, instance, _ := strings.Cut(key, "/")
		if s := p.states[program]; s == nil || s.Processes[instance] == nil {
			delete(p.refused, key)
		}
	}
}

// stopLaunch stops l: at once when grace is zero, otherwise in the
// background, so that waiting for the process to end does not hold up the
// supervision of the other programs. It reports whether the stop has
// finished, and its error. A stop in progress is never started twice.
func (p *programs) stopLaunch(ctx context.Context, l Launch, grace time.Duration) (finished bool, err error) {
	if started, finished, err := p.stopResult(l); started {
		return finished, err
	}
	if grace == 0 {
		err := p.cfg.Backend.Stop(ctx, l, 0)
		p.noteStop(l, err)
		return true, err
	}
	st := &stopping{done: make(chan struct{})}
	if p.stops == nil {
		p.stops = map[string]*stopping{}
	}
	p.stops[l.Nonce] = st
	p.stopsWG.Add(1)
	go func() {
		defer p.stopsWG.Done()
		st.err = p.cfg.Backend.Stop(ctx, l, grace)
		close(st.done)
	}()
	return false, nil
}

// noteStop records a failed stop of l, to report it while the retry runs.
func (p *programs) noteStop(l Launch, err error) {
	if err == nil {
		return
	}
	if p.stopFailed == nil {
		p.stopFailed = map[string]string{}
	}
	p.stopFailed[l.Nonce] = errorText(err)
}

// stopResult reports whether a background stop of l was started and, if it
// has finished, its error. A finished stop is forgotten.
func (p *programs) stopResult(l Launch) (started, finished bool, err error) {
	st := p.stops[l.Nonce]
	if st == nil {
		return false, false, nil
	}
	select {
	case <-st.done:
		delete(p.stops, l.Nonce)
		p.noteStop(l, st.err)
		return true, true, st.err
	default:
		return true, false, nil
	}
}

func (s *programState) remove(id string) {
	delete(s.Processes, id)
	if s.Current == id {
		s.Current = ""
	}
}

// stopAll stops every process of the program name. pending reports stops
// still in progress.
func (p *programs) stopAll(ctx context.Context, name string, s *programState, timeout time.Duration) (pending bool, err error) {
	var errs []error
	removed := false
	for id, inst := range s.Processes {
		finished, err := p.stopLaunch(ctx, inst.Launch, timeout)
		switch {
		case !finished:
			pending = true
		case err != nil:
			errs = append(errs, err)
		default:
			p.instanceEnded(name, s, id, nil)
			removed = true
		}
	}
	if removed {
		if err := p.save(); err != nil {
			return pending, err
		}
	}
	if err := errors.Join(errs...); err != nil {
		return pending, backendError{err}
	}
	return pending, nil
}

func (p *programs) program(ctx context.Context, c *Client, want Program, s *programState) ([]Status, error) {
	timeout := duration(want.Spec.StopTimeout, 20*time.Second, maxStopTimeout)
	if s.Digest != want.Digest {
		s.Digest, s.LastExit, s.Restarts, s.Failures, s.RetryAt = want.Digest, nil, 0, 0, time.Time{}
		if err := p.save(); err != nil {
			return nil, err
		}
	}
	p.prune(want.Name, s, s.Next)
	if want.Spec.Enabled != nil && !*want.Spec.Enabled {
		pending, err := p.stopAll(ctx, want.Name, s, timeout)
		if pending {
			// Running until they have stopped.
			return p.lastReported(want.Name, s, ""), err
		}
		return []Status{{ID: want.Name, Spec: want.Digest, State: StateStopped}}, err
	}
	now := p.cfg.Now()
	if current := s.Processes[s.Current]; current != nil && p.stops[current.Launch.Nonce] == nil {
		// An error here is the instance loop's below to handle.
		proc, err := p.cfg.Backend.Inspect(ctx, current.Launch)
		if err == nil && proc.Running {
			if _, _, err := p.tryRegister(ctx, c, current, true); err != nil {
				return nil, err
			}
		}
	}
	var candidate string
	var report []Status
	// stopping is set while a process of the program is being stopped: a
	// serial program's replacement starts only once it has stopped.
	stopping := false
	for id, inst := range s.Processes {
		retired := !inst.RetireAt.IsZero()
		obsolete := inst.Digest != want.Digest
		serial := want.Serial || want.Spec.Replace == nil
		started, finished, err := p.stopResult(inst.Launch)
		if !started && ((retired && !now.Before(inst.RetireAt)) || (obsolete && !retired && (id != s.Current || serial))) {
			delay := timeout
			if retired {
				delay = 0
			}
			started = true
			finished, err = p.stopLaunch(ctx, inst.Launch, delay)
		}
		if started {
			if !finished {
				// Running until it has stopped.
				stopping = true
				// Also after a restart of the supervisor, which started
				// the stop again with nothing reported for the instance.
				st := p.lastStatus(want.Name, id, inst)
				st.Current = st.Current && id == s.Current
				report = append(report, st)
				continue
			}
			if err != nil {
				return nil, backendError{err}
			}
			p.instanceEnded(want.Name, s, id, nil)
			if err := p.save(); err != nil {
				return nil, err
			}
			continue
		}
		proc, err := p.cfg.Backend.Inspect(ctx, inst.Launch)
		switch {
		case errors.Is(err, ErrImageMismatch):
			// The binary changed between the launch's check and its exec
			// (or the program exec'd another image): the process is not
			// the program Warren checked. It ends as a failed start,
			// and the error must not stall the supervision of the others.
			p.cfg.Log.Warn("stop program", "program", want.Name, "instance", id, "err", err)
			proc, err = Process{Exit: &Exit{At: now, Reason: ImageMismatchReason(inst.Launch.Binary.Path)}}, nil
		case errors.Is(err, ErrUnverifiable):
			// The process is the launch's own, but which image it runs
			// cannot be read, so it is never taken for the program
			// Warren checked. It ends as a failed start, like a mismatch.
			p.cfg.Log.Warn("stop program", "program", want.Name, "instance", id, "err", err)
			proc, err = Process{Exit: &Exit{At: now, Reason: UnverifiableReason(inst.Launch.Binary.Path)}}, nil
		}
		if err != nil {
			return nil, backendError{err}
		}
		if !proc.Running {
			if err := p.cfg.Backend.Stop(ctx, inst.Launch, 0); err != nil {
				return nil, backendError{err}
			}
			exit := proc.Exit
			if exit == nil {
				if why, mine := p.launched[inst.Launch.Nonce]; mine {
					// This supervisor launched it, so nobody was away:
					// it never ran, or ended without a trace. A failed
					// start, backed off like any other.
					reason := "the launch ended without a recorded status"
					if why != "" {
						reason = "the launch did not start: " + why
					}
					exit = &Exit{At: now, Reason: reason}
				} else {
					exit = &Exit{At: now, Reason: ExitUnknownReason}
				}
			}
			p.instanceEnded(want.Name, s, id, exit)
			if !obsolete && !retired {
				s.LastExit = exit
				s.Restarts++
				if exit.Reason == ExitUnknownReason {
					// The process may well have succeeded, so this is not
					// a known crash: it neither counts toward the
					// crash-loop backoff nor delays the restart.
					// shouldRestart still restarts it, as it cannot prove
					// a clean exit.
					s.RetryAt = time.Time{}
				} else {
					if !inst.AliveSince.IsZero() && now.Sub(inst.AliveSince) >= stableRun {
						s.Failures = 0
					}
					s.Failures++
					s.RetryAt = now.Add(restartDelay(s.Failures))
				}
			}
			if err := p.save(); err != nil {
				return nil, err
			}
			continue
		}
		if !obsolete && !retired {
			candidate = id
			if inst.AliveSince.IsZero() {
				inst.AliveSince = now
				if err := p.save(); err != nil {
					return nil, err
				}
			}
		}
		st := Status{ID: want.Name, Instance: id, Launch: inst.Launch.Nonce, Spec: inst.Digest, State: StateRunning,
			PID: proc.PID, Since: proc.Since, Restarts: s.Restarts, LastExit: s.LastExit, Current: id == s.Current}
		if !retired {
			ready, refused, err := p.tryRegister(ctx, c, inst, st.Current)
			st.Problem = refused
			if err != nil {
				// Warren may have dropped the connection or replaced its
				// desired set. Leave the processes as they were.
				return nil, err
			}
			if id == candidate && !st.Current {
				mode := ""
				if want.Spec.Replace != nil && !want.Serial {
					mode = want.Spec.Replace.Ready
					if mode == "" {
						mode = "presence"
					}
				}
				ready = (mode == "" || mode == "started" && !now.Before(inst.AliveSince.Add(2*time.Second))) ||
					((mode == "socket" || mode == "presence") && ready)
				if ready {
					// Publish the routing decision before moving to it and
					// before stopping the old process, including when
					// grace is zero. If Warren refuses it, nothing moves.
					_, refused, err := p.tryRegister(ctx, c, inst, true)
					if err != nil {
						return nil, err
					}
					if refused != "" {
						st.State, st.Problem = StateStarting, refused
						report = append(report, st)
						continue
					}
					if old := s.Processes[s.Current]; old != nil {
						old.RetireAt = now.Add(duration(want.Spec.Replace.Grace, 0, maxReplaceGrace))
					}
					s.Current = id
					if err := p.save(); err != nil {
						return nil, err
					}
					st.Current = true
					for i := range report {
						report[i].Current = false
					}
				} else {
					st.State = StateStarting
				}
			}
		}
		report = append(report, st)
	}
	if candidate == "" && !stopping && len(s.Processes) < 2 && !now.Before(s.RetryAt) && shouldRestart(want, s.LastExit) {
		s.Next++
		id := "i" + strconv.FormatUint(s.Next, 10)
		env := Launch{Env: want.Spec.Env}.Environment()
		for key := range env {
			switch strings.ToUpper(key) {
			case "WARREN_SUPERVISOR_SOCK", "WARREN_RESTORE", "WARREN_SEED", "WARREN_PROGRAM_DIR", "WARREN_PROGRAM_STATE_DIR", "WARREN_INSTANCE":
				delete(env, key)
			}
		}
		env["WARREN_PROGRAM_DIR"] = filepath.Join(p.cfg.Seed.RuntimeDir, "programs", want.Name)
		env["WARREN_PROGRAM_STATE_DIR"] = ProgramStateDir(p.cfg.Seed.StateDir, want.Name)
		env["WARREN_INSTANCE"] = id
		dir := want.Spec.Workdir
		if dir == "" {
			dir, _ = os.UserHomeDir()
		}
		launch := Launch{Binary: want.Binary, Mesh: p.cfg.Seed.Mesh, Program: want.Name, Instance: id, Nonce: Nonce(),
			Args: want.Spec.Args, Env: env, SecretEnv: want.SecretEnv, Dir: dir, Log: LogPath(p.cfg.Seed.StateDir, want.Name, id)}
		inst := &instance{Launch: launch, Digest: want.Digest}
		s.Processes[id] = inst
		if err := p.save(); err != nil {
			return nil, err
		}
		if p.launched == nil {
			p.launched = map[string]string{}
		}
		if _, err := p.register(ctx, c, inst, false); err != nil {
			var se *StatusError
			if errors.As(err, &se) {
				p.launched[launch.Nonce] = "Warren refused its registration: " + err.Error()
			} else {
				p.launched[launch.Nonce] = "could not reach Warren to register: " + err.Error()
			}
		} else {
			p.launched[launch.Nonce] = ""
			report = append(report, Status{ID: want.Name, Instance: id, Launch: launch.Nonce, Spec: want.Digest, State: StateStarting})
			if err := p.cfg.Backend.Start(ctx, launch); err != nil {
				p.launched[launch.Nonce] = err.Error()
				if ctx.Err() == nil {
					p.cfg.Log.Warn("start program", "program", want.Name, "instance", id, "err", err)
				}
			}
		}
	}
	if len(report) == 0 {
		state := StateStarting
		if s.LastExit != nil {
			state = StateFailed
		}
		report = append(report, Status{ID: want.Name, Spec: want.Digest, State: state, LastExit: s.LastExit, Restarts: s.Restarts})
	}
	return report, nil
}

func (p *programs) register(ctx context.Context, c *Client, inst *instance, current bool) (bool, error) {
	var result struct{ Ready bool }
	l := inst.Launch
	err := c.Do(ctx, http.MethodPost, "instance", InstanceRequest{Program: l.Program, Instance: l.Instance, Launch: l.Nonce, Current: current}, &result)
	return result.Ready, err
}

// tryRegister registers an instance. Warren refusing it (an error status)
// concerns this instance only and must not stop the supervision of any
// other program: it is logged once per instance and error, returned as
// refused text for the instance's Status, and counts as not ready. A lost
// connection is returned as err, so the loop reconnects.
func (p *programs) tryRegister(ctx context.Context, c *Client, inst *instance, current bool) (ready bool, refused string, err error) {
	ready, err = p.register(ctx, c, inst, current)
	key := inst.Launch.Program + "/" + inst.Launch.Instance
	var se *StatusError
	if errors.As(err, &se) && ctx.Err() == nil {
		refused = err.Error()
		if p.refused == nil {
			p.refused = map[string]string{}
		}
		if p.refused[key] != refused {
			p.refused[key] = refused
			p.cfg.Log.Warn("register instance", "program", inst.Launch.Program, "instance", inst.Launch.Instance, "err", err)
		}
		return false, refused, nil
	}
	if err == nil {
		delete(p.refused, key)
	}
	return ready, "", err
}

func shouldRestart(want Program, last *Exit) bool {
	if last == nil {
		return true
	}
	switch want.Spec.Restart {
	case "never":
		return false
	case "on-failure":
		return last.Code == nil || *last.Code != 0
	default:
		return true
	}
}

// stop stops every process of every program, all at once, and waits for
// them. It runs once the supervision loop has returned.
func (p *programs) stop(ctx context.Context) error {
	p.stopsWG.Wait()
	clear(p.stops)
	type result struct {
		name string
		s    *programState
		id   string
		err  error
	}
	results := make(chan result)
	n := 0
	for name, s := range p.states {
		for id, inst := range s.Processes {
			n++
			go func() {
				err := p.cfg.Backend.Stop(ctx, inst.Launch, 20*time.Second)
				if err != nil {
					err = fmt.Errorf("stop %s/%s: %w", name, id, err)
				}
				results <- result{name, s, id, err}
			}()
		}
	}
	var errs []error
	for range n {
		r := <-results
		if r.err != nil {
			errs = append(errs, r.err)
			continue
		}
		p.instanceEnded(r.name, r.s, r.id, nil)
	}
	if n > 0 {
		errs = append(errs, p.save())
	}
	return errors.Join(errs...)
}
