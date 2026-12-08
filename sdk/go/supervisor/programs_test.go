package supervisor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// runningBackend reports every started launch as running.
type runningBackend struct {
	mu      sync.Mutex
	started map[string]bool
	exit    *Exit // what Inspect reports for a process that is not running
}

func (b *runningBackend) Start(_ context.Context, l Launch) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.started[l.Program] = true
	return nil
}
func (b *runningBackend) Inspect(_ context.Context, l Launch) (Process, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return Process{Running: b.started[l.Program], PID: 1, Since: time.Now(), Exit: b.exit}, nil
}
func (b *runningBackend) Stop(context.Context, Launch, time.Duration) error { return nil }

// Warren refusing the registration of one program's instance must not stop
// the supervision of the others.
func TestRegisterRefusalKeepsOthers(t *testing.T) {
	dir, err := os.MkdirTemp("", "supreg")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	var refuse atomic.Bool
	mux := http.NewServeMux()
	mux.HandleFunc(Prefix+"instance", func(w http.ResponseWriter, r *http.Request) {
		var req InstanceRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		if refuse.Load() && req.Program == "bad" {
			http.Error(w, "secrets of bad: boom", http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]bool{"Ready": true})
	})
	sock := filepath.Join(dir, "s.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: mux}
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })

	seed := testSeed(t)
	backend := &runningBackend{started: map[string]bool{}}
	seed.StateDir = dir
	logs := &strings.Builder{}
	p, err := openPrograms(ProgramConfig{Seed: seed, Backend: backend, Log: slog.New(slog.NewTextHandler(logs, nil))})
	if err != nil {
		t.Fatal(err)
	}
	c := NewClient(sock)
	defer c.Close()
	digest := "sha256:" + strings.Repeat("a", 64)
	desired := Desired{Programs: []Program{
		{Name: "bad", Digest: digest, Binary: seed.Supervisor},
		{Name: "good", Digest: digest, Binary: seed.Supervisor},
	}}
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		if _, err := p.reconcile(ctx, c, desired); err != nil {
			t.Fatal(err)
		}
	}
	refuse.Store(true)
	p.refused = map[string]string{"gone/i9": "stale"}
	report, err := p.reconcile(ctx, c, desired)
	if err != nil {
		t.Fatalf("one program's refused registration aborted the loop: %v", err)
	}
	seen := map[string]bool{}
	for _, st := range report.Instances {
		seen[st.ID] = true
		if st.ID == "bad" && !strings.Contains(st.Problem, "boom") {
			t.Fatalf("the refusal is not in the instance's status: %+v", st)
		}
	}
	// Further ticks report it again but log it once.
	for i := 0; i < 3; i++ {
		if _, err := p.reconcile(ctx, c, desired); err != nil {
			t.Fatal(err)
		}
	}
	if len(p.refused) != 1 {
		t.Fatalf("refused %v", p.refused)
	}
	if n := strings.Count(logs.String(), "register instance"); n != 1 {
		t.Fatalf("the refusal was logged %d times:\n%s", n, logs.String())
	}
	if !seen["bad"] || !seen["good"] {
		t.Fatalf("report %+v", report)
	}
}

// A refused registration of the new instance as current must not move
// s.Current or retire the old instance.
func TestRefusedRegistrationKeepsRollout(t *testing.T) {
	dir, err := os.MkdirTemp("", "supreg")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	var refuse atomic.Bool
	mux := http.NewServeMux()
	mux.HandleFunc(Prefix+"instance", func(w http.ResponseWriter, r *http.Request) {
		var req InstanceRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		if refuse.Load() && req.Current && req.Instance != "i1" {
			http.Error(w, "no", http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]bool{"Ready": true})
	})
	sock := filepath.Join(dir, "s.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: mux}
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })
	seed := testSeed(t)
	seed.StateDir = dir
	backend := &runningBackend{started: map[string]bool{}}
	p, err := openPrograms(ProgramConfig{Seed: seed, Backend: backend, Log: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	c := NewClient(sock)
	defer c.Close()
	ctx := context.Background()
	prog := func(d string) Desired {
		return Desired{Programs: []Program{{Name: "app", Digest: "sha256:" + strings.Repeat(d, 64), Binary: seed.Supervisor,
			Spec: ProgramSpec{Replace: &Replace{Ready: "presence", Grace: "1h"}}}}}
	}
	for i := 0; i < 3; i++ {
		if _, err := p.reconcile(ctx, c, prog("a")); err != nil {
			t.Fatal(err)
		}
	}
	if p.states["app"].Current != "i1" {
		t.Fatalf("current %q", p.states["app"].Current)
	}
	refuse.Store(true)
	for i := 0; i < 4; i++ {
		if _, err := p.reconcile(ctx, c, prog("b")); err != nil {
			t.Fatal(err)
		}
	}
	s := p.states["app"]
	if s.Current != "i1" || !s.Processes["i1"].RetireAt.IsZero() {
		t.Fatalf("the rollout moved on a refused registration: current %q, retire %v", s.Current, s.Processes["i1"].RetireAt)
	}
	refuse.Store(false)
	for i := 0; i < 3; i++ {
		if _, err := p.reconcile(ctx, c, prog("b")); err != nil {
			t.Fatal(err)
		}
	}
	if s.Current == "i1" {
		t.Fatal("the rollout never completed once Warren accepted")
	}
}

// mismatchBackend runs every started launch; the launches of "bad" run
// another image than their binary until stopped.
type mismatchBackend struct {
	runningBackend
	stopped []string
}

func (b *mismatchBackend) Inspect(ctx context.Context, l Launch) (Process, error) {
	p, err := b.runningBackend.Inspect(ctx, l)
	b.mu.Lock()
	defer b.mu.Unlock()
	if l.Program == "bad" && p.Running {
		return Process{PID: p.PID}, fmt.Errorf("pid %d %w", p.PID, ErrImageMismatch)
	}
	return p, err
}

func (b *mismatchBackend) Stop(_ context.Context, l Launch, _ time.Duration) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.stopped = append(b.stopped, l.Program+"/"+l.Instance)
	b.started[l.Program] = false
	return nil
}

// A launch whose process runs another image than its binary is stopped and
// counted as a failed start; it must not stop the supervision of the others.
func TestImageMismatchKeepsOthers(t *testing.T) {
	dir, err := os.MkdirTemp("", "supimg")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	mux := http.NewServeMux()
	mux.HandleFunc(Prefix+"instance", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]bool{"Ready": true})
	})
	sock := filepath.Join(dir, "s.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: mux}
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })

	seed := testSeed(t)
	seed.StateDir = dir
	backend := &mismatchBackend{runningBackend: runningBackend{started: map[string]bool{}}}
	p, err := openPrograms(ProgramConfig{Seed: seed, Backend: backend, Log: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	c := NewClient(sock)
	defer c.Close()
	digest := "sha256:" + strings.Repeat("a", 64)
	desired := Desired{Programs: []Program{
		{Name: "bad", Digest: digest, Binary: seed.Supervisor},
		{Name: "good", Digest: digest, Binary: seed.Supervisor},
	}}
	ctx := context.Background()
	// The first tick starts both; the second finds bad running another image.
	var report StatusReport
	for i := 0; i < 2; i++ {
		if report, err = p.reconcile(ctx, c, desired); err != nil {
			t.Fatalf("tick %d: %v", i, err)
		}
	}
	states := map[string]string{}
	for _, st := range report.Instances {
		if st.State == StateEnded { // bad's first instance
			continue
		}
		states[st.ID] = st.State
		if st.ID == "bad" && (st.LastExit == nil || st.LastExit.Reason != ImageMismatchReason(seed.Supervisor.Path)) {
			t.Fatalf("bad's last exit does not say why: %+v", st.LastExit)
		}
	}
	if states["good"] != StateRunning || states["bad"] != StateFailed {
		t.Fatalf("report %+v", report.Instances)
	}
	if len(backend.stopped) != 1 || backend.stopped[0] != "bad/i1" {
		t.Fatalf("stopped %v", backend.stopped)
	}
	if s := p.states["bad"]; s.Restarts != 1 || s.LastExit == nil || len(s.Processes) != 0 {
		t.Fatalf("bad after the mismatch: %+v", s)
	}
}

// An instance whose process is gone is reported as ended, with its exit,
// until Warren has accepted a report that carries it, also by a supervisor
// that restarted in between. The supervisor never removes anything in the
// instance directory: that is Warren's, on ended. Stopping every program
// (the supervisor shutting down) ends their instances the same way.
func TestInstanceEndedReportedUntilAccepted(t *testing.T) {
	dir, err := os.MkdirTemp("", "supend")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	mux := http.NewServeMux()
	mux.HandleFunc(Prefix+"instance", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]bool{"Ready": true})
	})
	sock := filepath.Join(dir, "s.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: mux}
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })

	seed := testSeed(t)
	seed.StateDir = dir
	seed.RuntimeDir = filepath.Join(dir, "r")
	backend := &runningBackend{started: map[string]bool{}}
	cfg := ProgramConfig{Seed: seed, Backend: backend, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	p, err := openPrograms(cfg)
	if err != nil {
		t.Fatal(err)
	}
	c := NewClient(sock)
	defer c.Close()
	digest := "sha256:" + strings.Repeat("a", 64)
	desired := Desired{Programs: []Program{{Name: "app", Digest: digest, Binary: seed.Supervisor}}}
	ctx := context.Background()
	if _, err := p.reconcile(ctx, c, desired); err != nil {
		t.Fatal(err)
	}
	nonce := p.states["app"].Processes["i1"].Launch.Nonce
	secret := filepath.Join(seed.RuntimeDir, "programs", "app", "i1", "secrets", "db", "password")
	if err := os.MkdirAll(filepath.Dir(secret), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(secret, []byte("hunter2"), 0o600); err != nil {
		t.Fatal(err)
	}
	backend.mu.Lock()
	backend.started["app"] = false // the process ended
	backend.mu.Unlock()
	ended := func(report StatusReport, id string) *Status {
		for i, st := range report.Instances {
			if st.Instance == id && st.State == StateEnded {
				return &report.Instances[i]
			}
		}
		return nil
	}
	report, err := p.reconcile(ctx, c, desired)
	if err != nil {
		t.Fatal(err)
	}
	if st := ended(report, "i1"); st == nil || st.Launch != nonce || st.Spec != digest || st.LastExit == nil {
		t.Fatalf("the ended instance is not reported as ended with its exit: %+v", report.Instances)
	}
	if _, err := os.Stat(secret); err != nil {
		t.Fatalf("the supervisor removed the secret file, which is Warren's: %v", err)
	}
	if _, err := os.Stat(filepath.Dir(filepath.Dir(filepath.Dir(secret)))); err != nil {
		t.Fatalf("the supervisor removed the instance directory, which is Warren's: %v", err)
	}
	// Not accepted yet, and the supervisor restarts: still reported.
	p, err = openPrograms(cfg)
	if err != nil {
		t.Fatal(err)
	}
	report, err = p.reconcile(ctx, c, desired)
	if err != nil {
		t.Fatal(err)
	}
	if ended(report, "i1") == nil {
		t.Fatalf("a restarted supervisor forgot an ended instance Warren had not accepted: %+v", report.Instances)
	}
	if err := p.accepted(report); err != nil {
		t.Fatal(err)
	}
	report, err = p.reconcile(ctx, c, desired)
	if err != nil {
		t.Fatal(err)
	}
	if ended(report, "i1") != nil {
		t.Fatalf("an accepted ended instance is reported again: %+v", report.Instances)
	}
	testwait.For(t, "the restart of app as i2", func() bool { // after the restart backoff
		if _, err := p.reconcile(ctx, c, desired); err != nil {
			t.Fatal(err)
		}
		return p.states["app"].Processes["i2"] != nil
	})
	if err := p.stop(ctx); err != nil {
		t.Fatal(err)
	}
	p, err = openPrograms(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if e := p.states["app"].Ended; len(e) != 1 || e[0].Instance != "i2" {
		t.Fatalf("an instance stopped at shutdown is not recorded as ended: %+v", e)
	}
}

// brokenBackend runs every started launch. Inspect and Stop fail for the
// launches of the programs in broken, as for a process the backend cannot
// read; unverifiable ones report ErrUnverifiable, as for a launch's own
// process that is not dumpable.
type brokenBackend struct {
	runningBackend
	broken, unverifiable map[string]bool
	stopped              []string
}

func (b *brokenBackend) Inspect(ctx context.Context, l Launch) (Process, error) {
	p, err := b.runningBackend.Inspect(ctx, l)
	b.mu.Lock()
	defer b.mu.Unlock()
	switch {
	case b.broken[l.Program]:
		return Process{}, fmt.Errorf("open /proc/%d/environ: permission denied", p.PID)
	case b.unverifiable[l.Program] && p.Running:
		return Process{PID: p.PID}, fmt.Errorf("pid %d %w", p.PID, ErrUnverifiable)
	}
	return p, err
}

func (b *brokenBackend) Stop(_ context.Context, l Launch, _ time.Duration) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.broken[l.Program] {
		return errors.New("stop failed")
	}
	b.stopped = append(b.stopped, l.Program+"/"+l.Instance)
	b.started[l.Program] = false
	return nil
}

// A Backend error for one program must not stop the supervision of the
// others: the other programs are started, inspected and stopped as usual,
// and the error is that program's status, logged once. A first pass that
// fails reports the program as failed.
func TestBackendErrorKeepsOthers(t *testing.T) {
	dir, err := os.MkdirTemp("", "supbad")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	mux := http.NewServeMux()
	mux.HandleFunc(Prefix+"instance", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]bool{"Ready": true})
	})
	sock := filepath.Join(dir, "s.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: mux}
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })

	seed := testSeed(t)
	seed.StateDir = dir
	backend := &brokenBackend{runningBackend: runningBackend{started: map[string]bool{}},
		broken: map[string]bool{}, unverifiable: map[string]bool{}}
	logs := &strings.Builder{}
	p, err := openPrograms(ProgramConfig{Seed: seed, Backend: backend, Log: slog.New(slog.NewTextHandler(logs, nil))})
	if err != nil {
		t.Fatal(err)
	}
	c := NewClient(sock)
	defer c.Close()
	digest := "sha256:" + strings.Repeat("a", 64)
	prog := func(name string) Program { return Program{Name: name, Digest: digest, Binary: seed.Supervisor} }
	// "a" sorts before the others, so an aborted pass would skip them.
	desired := Desired{Programs: []Program{prog("a"), prog("gone"), prog("good"), prog("hard")}}
	ctx := context.Background()
	for i := 0; i < 2; i++ {
		if _, err := p.reconcile(ctx, c, desired); err != nil {
			t.Fatal(err)
		}
	}
	backend.mu.Lock()
	backend.broken["a"], backend.broken["gone"], backend.unverifiable["hard"] = true, true, true
	backend.started["good"] = false // good exits and must be restarted
	backend.mu.Unlock()
	// gone is removed from the desired set: its Stop fails too.
	desired.Programs = []Program{prog("a"), prog("good"), prog("hard")}
	var report StatusReport
	byID := map[string]Status{}
	// good's restart waits out its backoff.
	testwait.For(t, "good to be restarted", func() bool {
		if report, err = p.reconcile(ctx, c, desired); err != nil {
			t.Fatalf("one program's backend error aborted the pass: %v", err)
		}
		for _, st := range report.Instances {
			if st.State != StateEnded { // good's first instance
				byID[st.ID] = st
			}
		}
		return byID["good"].State == StateRunning
	})
	// a's and gone's processes may still run: their instances stay in the
	// report, not ended, so Warren keeps their instance directories, with
	// the error.
	for _, name := range []string{"a", "gone"} {
		if st := byID[name]; st.Instance != "i1" || !strings.Contains(st.Error, "permission denied") && !strings.Contains(st.Error, "stop failed") {
			t.Fatalf("%s's error is not its status: %+v", name, st)
		}
	}
	if st := byID["good"]; st.State != StateRunning || st.Error != "" {
		t.Fatalf("good was not supervised past a's error: %+v", st)
	}
	if s := p.states["good"]; s.Restarts != 1 {
		t.Fatalf("good exited but was not restarted: %+v", s)
	}
	if st := byID["hard"]; st.LastExit == nil || st.LastExit.Reason != UnverifiableReason(seed.Supervisor.Path) {
		t.Fatalf("hard's last exit does not say why: %+v", st)
	}
	if !slices.Contains(backend.stopped, "hard/i1") {
		t.Fatalf("hard's unverifiable process was not stopped: %v", backend.stopped)
	}
	if len(p.states["gone"].Processes) != 1 {
		t.Fatalf("gone's failed stop forgot its process: %+v", p.states["gone"])
	}
	for _, name := range []string{"a", "gone"} {
		if n := strings.Count(logs.String(), "program="+name+" "); n != 1 {
			t.Fatalf("%s's error was logged %d times:\n%s", name, n, logs.String())
		}
	}
	// Once the backend recovers, the errors clear and gone is stopped.
	backend.mu.Lock()
	backend.broken = map[string]bool{}
	backend.mu.Unlock()
	testwait.For(t, "gone to be stopped", func() bool {
		if report, err = p.reconcile(ctx, c, desired); err != nil {
			t.Fatal(err)
		}
		return len(p.states["gone"].Processes) == 0
	})
	for _, st := range report.Instances {
		if st.Error != "" || st.ID == "gone" && (st.Instance != "i1" || st.State != StateEnded) {
			t.Fatalf("after recovery: %+v", st)
		}
	}
	if len(p.failed) != 0 {
		t.Fatalf("after recovery: failed %v", p.failed)
	}
}

// A program whose very first pass fails is reported failed, with the error,
// and keeps its recorded instance in the report.
func TestBackendErrorBeforeAnyReport(t *testing.T) {
	seed := testSeed(t)
	seed.StateDir = t.TempDir()
	backend := &brokenBackend{runningBackend: runningBackend{started: map[string]bool{}}, broken: map[string]bool{"a": true}}
	p, err := openPrograms(ProgramConfig{Seed: seed, Backend: backend, Log: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	// A recorded instance from an earlier supervisor, never reported.
	p.states["a"] = &programState{Digest: "sha256:" + strings.Repeat("a", 64), Current: "i1",
		Processes: map[string]*instance{"i1": {Launch: Launch{Program: "a", Instance: "i1", Nonce: Nonce()}, Digest: "sha256:" + strings.Repeat("a", 64)}}}
	report, err := p.reconcile(context.Background(), nil, Desired{Programs: []Program{{Name: "a", Digest: "sha256:" + strings.Repeat("a", 64), Binary: seed.Supervisor}}})
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Instances) != 1 || report.Instances[0].State != StateFailed || report.Instances[0].Error == "" ||
		report.Instances[0].Instance != "i1" {
		t.Fatalf("report %+v", report.Instances)
	}
}

// gatedStop is brokenBackend whose stops each wait for a value on release,
// or for it to close, so a test can hold a retried stop in progress.
type gatedStop struct {
	*brokenBackend
	release chan struct{}
}

func (b *gatedStop) Stop(ctx context.Context, l Launch, grace time.Duration) error {
	<-b.release
	return b.brokenBackend.Stop(ctx, l, grace)
}

// A removed program whose stop failed keeps that error as its status while
// the stop is retried, until a stop succeeds. The retry used to report the
// instance as stopping with no error, so the error came and went from one
// pass to the next.
func TestStopErrorKeptWhileRetried(t *testing.T) {
	seed := testSeed(t)
	seed.StateDir = t.TempDir()
	backend := &gatedStop{release: make(chan struct{}), brokenBackend: &brokenBackend{
		runningBackend: runningBackend{started: map[string]bool{}}, broken: map[string]bool{"gone": true}}}
	p, err := openPrograms(ProgramConfig{Seed: seed, Backend: backend, Log: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		close(backend.release)
		p.stopsWG.Wait()
	})
	digest := "sha256:" + strings.Repeat("a", 64)
	p.states["gone"] = &programState{Digest: digest, Current: "i1",
		Processes: map[string]*instance{"i1": {Launch: Launch{Program: "gone", Instance: "i1", Nonce: Nonce()}, Digest: digest}}}
	gone := func(want string) {
		t.Helper()
		report, err := p.reconcile(context.Background(), nil, Desired{})
		if err != nil {
			t.Fatal(err)
		}
		if len(report.Instances) != 1 || report.Instances[0].Instance != "i1" || report.Instances[0].Error != want {
			t.Fatalf("want error %q, report %+v", want, report.Instances)
		}
	}
	gone("")                      // the first stop is in progress
	backend.release <- struct{}{} // and fails
	p.stopsWG.Wait()
	gone("stop failed") // the failed stop is reported
	gone("stop failed") // and stays while its retry is in progress
	if st := p.lastStatus("gone", "i1", p.states["gone"].Processes["i1"]); st.State != StateStopping {
		t.Fatalf("the retry is not in progress: %+v", st)
	}
}

// slowBackend runs every started launch. Stopping a launch of a program in
// slow with a grace period waits until release is closed, as for a process
// that ignores SIGTERM; graces records the grace of each stop.
type slowBackend struct {
	runningBackend
	slow    map[string]bool
	release chan struct{}
	graces  []time.Duration
	starts  map[string]int
}

func (b *slowBackend) Start(ctx context.Context, l Launch) error {
	b.mu.Lock()
	b.starts[l.Program]++
	b.mu.Unlock()
	return b.runningBackend.Start(ctx, l)
}

func (b *slowBackend) Stop(_ context.Context, l Launch, grace time.Duration) error {
	b.mu.Lock()
	slow := b.slow[l.Program] && grace > 0
	if slow {
		b.graces = append(b.graces, grace)
	}
	b.mu.Unlock()
	if slow {
		<-b.release
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.started[l.Program] = false
	return nil
}

// A stop that waits out a long stopTimeout runs in the background: the
// pass goes on and the other programs are supervised meanwhile. The
// program's processes stay in the report until they have stopped, a serial
// program's replacement starts only then, and stopTimeout is capped.
func TestSlowStopKeepsOthers(t *testing.T) {
	dir, err := os.MkdirTemp("", "supslow")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	mux := http.NewServeMux()
	mux.HandleFunc(Prefix+"instance", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]bool{"Ready": true})
	})
	sock := filepath.Join(dir, "s.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: mux}
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })

	seed := testSeed(t)
	seed.StateDir = dir
	backend := &slowBackend{runningBackend: runningBackend{started: map[string]bool{}},
		slow: map[string]bool{"off": true, "ser": true}, release: make(chan struct{}), starts: map[string]int{}}
	released := false
	t.Cleanup(func() {
		if !released {
			close(backend.release)
		}
	})
	p, err := openPrograms(ProgramConfig{Seed: seed, Backend: backend, Log: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	c := NewClient(sock)
	defer c.Close()
	ctx := context.Background()
	reconcile := func(desired Desired) StatusReport {
		t.Helper()
		type result struct {
			report StatusReport
			err    error
		}
		done := make(chan result, 1)
		go func() {
			report, err := p.reconcile(ctx, c, desired)
			done <- result{report, err}
		}()
		r, _ := testwait.Recv(t, done, "a reconcile pass to return")
		if r.err != nil {
			t.Fatal(r.err)
		}
		return r.report
	}
	digest := func(d string) string { return "sha256:" + strings.Repeat(d, 64) }
	off := false
	prog := func(name, d string, enabled *bool) Program {
		return Program{Name: name, Digest: digest(d), Binary: seed.Supervisor, Spec: ProgramSpec{StopTimeout: "1000h", Enabled: enabled}}
	}
	for i := 0; i < 2; i++ {
		reconcile(Desired{Programs: []Program{prog("good", "a", nil), prog("off", "a", nil), prog("ser", "a", nil)}})
	}
	// off has a secret file, which stays: it is Warren's.
	offSecrets := filepath.Join(seed.RuntimeDir, "programs", "off", "i1", "secrets")
	if err := os.MkdirAll(offSecrets, 0o700); err != nil {
		t.Fatal(err)
	}
	// off is disabled, ser gets a new digest, and good exits.
	backend.mu.Lock()
	backend.started["good"] = false
	backend.mu.Unlock()
	desired := Desired{Programs: []Program{prog("good", "a", nil), prog("off", "a", &off), prog("ser", "b", nil)}}
	byID := map[string][]Status{}
	testwait.For(t, "good to be restarted while the others stop", func() bool {
		clear(byID)
		for _, st := range reconcile(desired).Instances {
			if st.State != StateEnded { // good's first instance
				byID[st.ID] = append(byID[st.ID], st)
			}
		}
		g := byID["good"]
		return len(g) == 1 && g[0].State == StateRunning
	})
	for _, name := range []string{"off", "ser"} {
		if st := byID[name]; len(st) != 1 || st[0].Instance != "i1" || st[0].State != StateStopping {
			t.Fatalf("%s while stopping: %+v", name, st)
		}
	}
	backend.mu.Lock()
	graces, serStarts := slices.Clone(backend.graces), backend.starts["ser"]
	backend.mu.Unlock()
	if len(graces) != 2 || graces[0] != maxStopTimeout || graces[1] != maxStopTimeout {
		t.Fatalf("stop graces %v, want two of %v", graces, maxStopTimeout)
	}
	if serStarts != 1 || len(p.states["ser"].Processes) != 1 {
		t.Fatalf("ser's replacement started before its old process stopped: %d starts, %+v", serStarts, p.states["ser"])
	}
	if _, err := os.Stat(offSecrets); err != nil {
		t.Fatalf("off's secrets went before its process stopped: %v", err)
	}
	close(backend.release)
	released = true
	testwait.For(t, "off to be stopped and ser replaced", func() bool {
		clear(byID)
		for _, st := range reconcile(desired).Instances {
			byID[st.ID] = append(byID[st.ID], st)
		}
		o, s := byID["off"], byID["ser"]
		return len(o) == 2 && o[0].State == StateStopped && o[1].Instance == "i1" && o[1].State == StateEnded &&
			len(s) == 2 && s[0].Instance == "i2" && s[0].State == StateRunning && s[1].Instance == "i1" && s[1].State == StateEnded
	})
	if _, err := os.Stat(offSecrets); err != nil {
		t.Fatalf("the supervisor removed off's secrets, which are Warren's: %v", err)
	}
}

// A supervisor that restarted while an instance was being stopped starts
// the stop again and keeps reporting the instance until it has stopped,
// though it never reported it before: Warren would otherwise remove the
// instance directory of a process still draining.
func TestRestartedStopStaysReported(t *testing.T) {
	seed := testSeed(t)
	seed.StateDir = t.TempDir()
	backend := &slowBackend{runningBackend: runningBackend{started: map[string]bool{"ser": true}},
		slow: map[string]bool{"ser": true}, release: make(chan struct{}), starts: map[string]int{}}
	p, err := openPrograms(ProgramConfig{Seed: seed, Backend: backend, Log: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	released := false
	t.Cleanup(func() {
		if !released {
			close(backend.release)
		}
		p.stopsWG.Wait()
	})
	old, digest := "sha256:"+strings.Repeat("a", 64), "sha256:"+strings.Repeat("b", 64)
	nonce := Nonce()
	// The process of an earlier supervisor, adopted with an old digest and
	// no longer current, so it is stopped.
	p.states["ser"] = &programState{Digest: digest, Next: 1,
		Processes: map[string]*instance{"i1": {Launch: Launch{Program: "ser", Instance: "i1", Nonce: nonce}, Digest: old}}}
	desired := Desired{Programs: []Program{{Name: "ser", Digest: digest, Binary: seed.Supervisor, Spec: ProgramSpec{StopTimeout: "1m"}}}}
	for i := 0; i < 2; i++ {
		report, err := p.reconcile(context.Background(), nil, desired)
		if err != nil {
			t.Fatal(err)
		}
		if len(report.Instances) != 1 || report.Instances[0].Instance != "i1" || report.Instances[0].Launch != nonce ||
			report.Instances[0].State != StateStopping {
			t.Fatalf("pass %d: the instance being stopped is not reported: %+v", i, report.Instances)
		}
	}
	close(backend.release)
	released = true
}

// The restart backoff starts afresh after an instance has run for
// stableRun, and keeps doubling for exits that come sooner.
func TestBackoffResetsAfterStableRun(t *testing.T) {
	seed := testSeed(t)
	seed.StateDir = t.TempDir()
	one := 1
	backend := &runningBackend{started: map[string]bool{}, exit: &Exit{Code: &one}}
	clock := newTestClock()
	p, err := openPrograms(ProgramConfig{Seed: seed, Backend: backend, Log: slog.New(slog.NewTextHandler(io.Discard, nil)), Now: clock.Now})
	if err != nil {
		t.Fatal(err)
	}
	digest := "sha256:" + strings.Repeat("a", 64)
	// Restart: never, so the pass records the exit and starts nothing.
	desired := Desired{Programs: []Program{{Name: "app", Digest: digest, Binary: seed.Supervisor, Spec: ProgramSpec{Restart: "never"}}}}
	failures := 9
	for _, c := range []struct {
		ran  time.Duration
		want time.Duration
	}{
		{time.Second, 30 * time.Second},       // the tenth quick exit in a row
		{stableRun, 150 * time.Millisecond},   // after a stable run
		{time.Second, 300 * time.Millisecond}, // the next quick exit doubles again
	} {
		now := clock.Now()
		// An instance that was seen running for ran, and has exited.
		p.states["app"] = &programState{Digest: digest, Current: "i1", Restarts: 9, Failures: failures,
			Processes: map[string]*instance{"i1": {Launch: Launch{Program: "app", Instance: "i1", Nonce: Nonce()}, Digest: digest,
				AliveSince: now.Add(-c.ran)}}}
		if _, err := p.reconcile(context.Background(), nil, desired); err != nil {
			t.Fatal(err)
		}
		s := p.states["app"]
		if delay := s.RetryAt.Sub(now); delay != c.want {
			t.Fatalf("after a run of %v: restart in %v, want %v", c.ran, delay, c.want)
		}
		if s.Restarts != 10 {
			t.Fatalf("restarts %d, want the lifetime count kept", s.Restarts)
		}
		failures = s.Failures
	}
}

// A process that exited while no supervisor watched it has no status. It is
// recorded as exactly that, not as a signal kill, it does not count toward
// the crash-loop backoff, and a policy that restarts on failure still
// restarts it, as a clean exit cannot be proven.
func TestUnknownExitIsNotACrash(t *testing.T) {
	seed := testSeed(t)
	seed.StateDir = t.TempDir()
	backend := &runningBackend{started: map[string]bool{}}
	p, err := openPrograms(ProgramConfig{Seed: seed, Backend: backend, Log: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	digest := "sha256:" + strings.Repeat("a", 64)
	desired := Desired{Programs: []Program{{Name: "app", Digest: digest, Binary: seed.Supervisor, Spec: ProgramSpec{Restart: "never"}}}}
	now := time.Now()
	p.states["app"] = &programState{Digest: digest, Current: "i1", Restarts: 2, Failures: 2,
		Processes: map[string]*instance{"i1": {Launch: Launch{Program: "app", Instance: "i1", Nonce: Nonce()}, Digest: digest,
			AliveSince: now.Add(-time.Second)}}}
	if _, err := p.reconcile(context.Background(), nil, desired); err != nil {
		t.Fatal(err)
	}
	s := p.states["app"]
	if e := s.LastExit; e == nil || e.Reason != ExitUnknownReason || e.Signal != "" || e.Code != nil {
		t.Fatalf("last exit %+v, want only the unknown-status reason", e)
	}
	if s.Failures != 2 || !s.RetryAt.IsZero() || s.Restarts != 3 {
		t.Fatalf("failures %d, retry at %v, restarts %d: an unknown exit must not feed the backoff", s.Failures, s.RetryAt, s.Restarts)
	}
	if !shouldRestart(Program{Spec: ProgramSpec{Restart: "on-failure"}}, s.LastExit) {
		t.Fatal("on-failure must still restart an exit whose status is unknown")
	}
	if shouldRestart(Program{Spec: ProgramSpec{Restart: "never"}}, s.LastExit) {
		t.Fatal("never must not restart")
	}
}

// An ended instance dropped past the cap, before Warren accepted it, is
// logged: its directory stays until Warren restarts.
func TestEndedPastTheCapIsLogged(t *testing.T) {
	seed := testSeed(t)
	seed.StateDir = t.TempDir()
	var logs strings.Builder
	p, err := openPrograms(ProgramConfig{Seed: seed, Backend: &runningBackend{started: map[string]bool{}},
		Log: slog.New(slog.NewTextHandler(&logs, nil))})
	if err != nil {
		t.Fatal(err)
	}
	s := &programState{Processes: map[string]*instance{}}
	for i := 0; i <= maxEnded; i++ {
		id := "i" + strconv.Itoa(i+1)
		s.Processes[id] = &instance{Launch: Launch{Program: "app", Instance: id, Nonce: Nonce()}}
		p.instanceEnded("app", s, id, nil)
	}
	if len(s.Ended) != maxEnded || !strings.Contains(logs.String(), "drop an ended instance") {
		t.Fatalf("%d ended kept, log %q", len(s.Ended), logs.String())
	}
}

// registrar serves Warren's instance registration on a socket, accepting
// every instance or refusing every one, and returns a client to it.
func registrar(t *testing.T, refuse bool) *Client {
	t.Helper()
	dir, err := os.MkdirTemp("", "supreg")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	mux := http.NewServeMux()
	mux.HandleFunc(Prefix+"instance", func(w http.ResponseWriter, r *http.Request) {
		if refuse {
			http.Error(w, "secrets: boom", http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]bool{"Ready": true})
	})
	ln, err := net.Listen("unix", filepath.Join(dir, "s.sock"))
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: mux}
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })
	c := NewClient(filepath.Join(dir, "s.sock"))
	t.Cleanup(func() { c.Close() })
	return c
}

// neverRunsBackend fails every Start (when startErr is set) and never has
// a process: Inspect reports no process and no exit, as both real
// backends do for a launch that never ran.
type neverRunsBackend struct{ startErr error }

func (b neverRunsBackend) Start(context.Context, Launch) error { return b.startErr }
func (b neverRunsBackend) Inspect(context.Context, Launch) (Process, error) {
	return Process{}, nil
}
func (b neverRunsBackend) Stop(context.Context, Launch, time.Duration) error { return nil }

// A launch this supervisor made that never ran (Start failed, or Warren
// refused the registration and Start was skipped) is a failed start: it
// counts toward the backoff and says why, instead of restarting on every
// pass as an exit nobody watched.
// testClock is a clock the test moves by hand: nothing in a test that uses
// it depends on how long a pass really takes.
type testClock struct {
	mu    sync.Mutex
	now   time.Time
	calls int
}

func newTestClock() *testClock { return &testClock{now: time.Unix(1_800_000_000, 0)} }

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls++
	return c.now
}

func (c *testClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func (c *testClock) Calls() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls
}

func TestLaunchThatNeverStartedBacksOff(t *testing.T) {
	for _, c := range []struct {
		name     string
		refuse   bool
		startErr error
		reason   string
	}{
		{"start fails", false, errors.New("binary verification failed: digest differs"), "the launch did not start: binary verification failed: digest differs"},
		{"registration refused", true, nil, "the launch did not start: Warren refused its registration"},
		{"Warren unreachable", false, nil, "the launch did not start: could not reach Warren to register"},
	} {
		t.Run(c.name, func(t *testing.T) {
			seed := testSeed(t)
			seed.StateDir = t.TempDir()
			clock := newTestClock()
			p, err := openPrograms(ProgramConfig{Seed: seed, Backend: neverRunsBackend{c.startErr}, Log: slog.New(slog.NewTextHandler(io.Discard, nil)), Now: clock.Now})
			if err != nil {
				t.Fatal(err)
			}
			client := registrar(t, c.refuse)
			if c.name == "Warren unreachable" {
				client = NewClient(filepath.Join(t.TempDir(), "none.sock"))
				t.Cleanup(func() { client.Close() })
			}
			digest := "sha256:" + strings.Repeat("a", 64)
			desired := Desired{Programs: []Program{{Name: "app", Digest: digest, Binary: seed.Supervisor, Spec: ProgramSpec{Restart: "always"}}}}
			ctx := context.Background()
			// Pass 1 launches i1, which never runs.
			if _, err := p.reconcile(ctx, client, desired); err != nil {
				t.Fatal(err)
			}
			// Pass 2 sees it gone.
			if _, err := p.reconcile(ctx, client, desired); err != nil {
				t.Fatal(err)
			}
			s := p.states["app"]
			if e := s.LastExit; e == nil || !strings.HasPrefix(e.Reason, c.reason) || e.Reason == ExitUnknownReason {
				t.Fatalf("last exit %+v, want reason %q", e, c.reason)
			}
			if s.Failures != 1 || s.RetryAt.IsZero() || s.Restarts != 1 {
				t.Fatalf("failures %d, retry at %v, restarts %d: a failed start must back off", s.Failures, s.RetryAt, s.Restarts)
			}
			// Further passes inside the backoff start nothing.
			for i := 0; i < 5; i++ {
				if _, err := p.reconcile(ctx, client, desired); err != nil {
					t.Fatal(err)
				}
			}
			if s.Next != 1 || s.Restarts != 1 {
				t.Fatalf("next %d, restarts %d: a launch that never ran restarted inside its backoff", s.Next, s.Restarts)
			}
			// Past the backoff, by the clock, it starts again.
			clock.Advance(restartDelay(1))
			if _, err := p.reconcile(ctx, client, desired); err != nil {
				t.Fatal(err)
			}
			if s.Next != 2 {
				t.Fatalf("next %d: the launch was not retried once the backoff had passed", s.Next)
			}
		})
	}
}

// A stopping instance reports its own stop error only: the program's last
// error may be another launch's failed start or inspection.
func TestStoppingInstanceShowsOnlyItsOwnStopError(t *testing.T) {
	seed := testSeed(t)
	seed.StateDir = t.TempDir()
	p, err := openPrograms(ProgramConfig{Seed: seed, Backend: &runningBackend{started: map[string]bool{}},
		Log: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	old := &instance{Launch: Launch{Program: "app", Instance: "old", Nonce: Nonce()}}
	other := &instance{Launch: Launch{Program: "app", Instance: "stuck", Nonce: Nonce()}}
	p.stops = map[string]*stopping{old.Launch.Nonce: {done: make(chan struct{})}, other.Launch.Nonce: {done: make(chan struct{})}}
	p.failed = map[string]string{"app": "launch of the new instance failed"}
	p.noteStop(other.Launch, errors.New("stop of the other failed"))
	if st := p.lastStatus("app", "old", old); st.State != StateStopping || st.Error != "" {
		t.Fatalf("the stopping instance shows an error that is not its own: %+v", st)
	}
	if st := p.lastStatus("app", "stuck", other); st.State != StateStopping || st.Error != "stop of the other failed" {
		t.Fatalf("the stopping instance lost its own stop error: %+v", st)
	}
}

// Seventy crash looping programs, each with a full list of ended instances,
// make a report over Warren's limit. It goes in batches that carry all the
// live entries, and accepting a batch forgets only what it carried, so the
// ended ones drain over a few reports.
func TestReportOverTheLimitDrainsInBatches(t *testing.T) {
	seed := testSeed(t)
	seed.StateDir = t.TempDir()
	p, err := openPrograms(ProgramConfig{Seed: seed, Backend: &runningBackend{started: map[string]bool{}}})
	if err != nil {
		t.Fatal(err)
	}
	const programs = 70
	for i := 0; i < programs; i++ {
		s := &programState{Processes: map[string]*instance{}}
		for j := 1; j <= maxEnded; j++ {
			s.Ended = append(s.Ended, endedInstance{Instance: "i" + strconv.Itoa(j), Launch: Nonce()})
		}
		p.states["p"+strconv.Itoa(i)] = s
	}
	full := func() StatusReport {
		var r StatusReport
		for i := 0; i < programs; i++ {
			name := "p" + strconv.Itoa(i)
			r.Instances = append(r.Instances, Status{ID: name, Instance: "i100", Launch: "live", State: StateRunning})
			r.Instances = append(r.Instances, p.endedStatus(name, p.states[name])...)
		}
		return r
	}
	if n := len(full().Instances); n <= MaxReportEntries {
		t.Fatalf("the probe has %d entries, not over the limit", n)
	}
	for round := 1; ; round++ {
		report := full()
		ended := 0
		for _, st := range report.Instances {
			if st.State == StateEnded {
				ended++
			}
		}
		if ended == 0 {
			if round > 3 {
				t.Fatalf("drained in %d reports, want at most 2", round-1)
			}
			return
		}
		batch := batchReport(report)
		live := 0
		for _, st := range batch.Instances {
			if st.State == StateRunning {
				live++
			}
		}
		if len(batch.Instances) > MaxReportEntries || live != programs {
			t.Fatalf("round %d: %d entries, %d of %d live", round, len(batch.Instances), live, programs)
		}
		if err := p.accepted(batch); err != nil {
			t.Fatal(err)
		}
		if round > 5 {
			t.Fatal("not draining")
		}
	}
}

// A refused report is logged, but once per interval, not on every attempt.
func TestRefusedReportIsLoggedOncePerInterval(t *testing.T) {
	seed := testSeed(t)
	seed.StateDir = t.TempDir()
	var logs strings.Builder
	now := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	p, err := openPrograms(ProgramConfig{Seed: seed, Backend: &runningBackend{started: map[string]bool{}},
		Log: slog.New(slog.NewTextHandler(&logs, nil)), Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	for range 50 {
		p.warnRefusedReport(errors.New("400 refused"))
		now = now.Add(150 * time.Millisecond)
	}
	if n := strings.Count(logs.String(), "report status"); n != 1 {
		t.Fatalf("logged %d times in one interval", n)
	}
	now = now.Add(putWarnEvery)
	p.warnRefusedReport(errors.New("400 refused"))
	if n := strings.Count(logs.String(), "report status"); n != 2 {
		t.Fatalf("logged %d times after the interval", n)
	}
}

// A launch gets WARREN_PROGRAM_STATE_DIR from the seed's state directory, and
// a value the Program's own env gives it is dropped, like the other names
// Warren sets.
func TestLaunchGetsProgramStateDir(t *testing.T) {
	dir, err := os.MkdirTemp("", "supstate")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	mux := http.NewServeMux()
	mux.HandleFunc(Prefix+"instance", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]bool{"Ready": true})
	})
	ln, err := net.Listen("unix", filepath.Join(dir, "s.sock"))
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: mux}
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })
	c := NewClient(filepath.Join(dir, "s.sock"))
	defer c.Close()

	seed := testSeed(t)
	seed.StateDir = dir
	seed.RuntimeDir = filepath.Join(dir, "r")
	backend := &runningBackend{started: map[string]bool{}}
	p, err := openPrograms(ProgramConfig{Seed: seed, Backend: backend, Log: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	spec := ProgramSpec{Env: map[string]string{"warren_program_state_dir": "/elsewhere"}}
	desired := Desired{Programs: []Program{{Name: "app", Spec: spec, Digest: "sha256:" + strings.Repeat("a", 64), Binary: seed.Supervisor}}}
	if _, err := p.reconcile(context.Background(), c, desired); err != nil {
		t.Fatal(err)
	}
	env := p.states["app"].Processes["i1"].Launch.Env
	if want := filepath.Join(dir, "programs", "app"); env["WARREN_PROGRAM_STATE_DIR"] != want {
		t.Fatalf("WARREN_PROGRAM_STATE_DIR = %q, want %q", env["WARREN_PROGRAM_STATE_DIR"], want)
	}
	if _, lower := env["warren_program_state_dir"]; lower {
		t.Fatal("the program's own spelling was kept")
	}
}
