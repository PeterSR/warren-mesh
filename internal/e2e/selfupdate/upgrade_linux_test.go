package selfupdate_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor/process"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

func TestMain(m *testing.M) {
	// The supervisor runs in this process, and the process backend starts
	// its helpers through this executable.
	if ok, err := process.RunHelper(os.Args[1:]); ok {
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	home, err := isolateHome()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	code := m.Run()
	if binaries.dir != "" {
		_ = os.RemoveAll(binaries.dir)
	}
	_ = os.RemoveAll(home)
	os.Exit(code)
}

var binaries struct {
	once           sync.Once
	old, candidate supervisor.Binary
	dir            string
	err            error
}

// isolateHome points HOME at a temporary directory, so the Warren processes
// the tests launch keep their machine-wide artifact store there, not in the
// user's home. The Go caches stay where they were.
func isolateHome() (string, error) {
	for _, name := range []string{"GOCACHE", "GOMODCACHE", "GOPATH"} {
		if os.Getenv(name) != "" {
			continue
		}
		out, err := exec.Command("go", "env", name).Output()
		if err != nil {
			return "", err
		}
		os.Setenv(name, strings.TrimSpace(string(out)))
	}
	home, err := os.MkdirTemp("", "warren-home-")
	if err != nil {
		return "", err
	}
	return home, os.Setenv("HOME", home)
}

func testBinary(path string) (supervisor.Binary, error) {
	hash, err := fsutil.SHA256File(path)
	return supervisor.Binary{Path: path, SHA256: hash}, err
}

func buildBinaries(t *testing.T) (supervisor.Binary, supervisor.Binary) {
	t.Helper()
	binaries.once.Do(func() {
		dir, err := os.MkdirTemp("", "upgrade-binaries-")
		if err != nil {
			binaries.err = err
			return
		}
		binaries.dir = dir
		build := func(tag string) (supervisor.Binary, error) {
			path := filepath.Join(dir, tag)
			cmd := exec.Command("go", "build", "-tags", tag, "-o", path, "../../../cmd/warren")
			cmd.Env = append(os.Environ(), "GOWORK=off")
			if out, err := cmd.CombinedOutput(); err != nil {
				return supervisor.Binary{}, fmt.Errorf("%w: %s", err, out)
			}
			return testBinary(path)
		}
		if binaries.old, err = build("warren_upgrade_test"); err != nil {
			binaries.err = err
			return
		}
		binaries.candidate, binaries.err = build("warren_upgrade_candidate")
	})
	if binaries.err != nil {
		t.Fatal(binaries.err)
	}
	return binaries.old, binaries.candidate
}

type localMesh struct {
	t                         *testing.T
	root                      string
	seed                      supervisor.Seed
	old, candidate            supervisor.Binary
	cancel                    context.CancelFunc
	done                      chan error
	ready, confirm, probation time.Duration
	promotionFault            func(string) error
	log                       *os.File
}

func meshForUpgrade(t *testing.T) *localMesh {
	t.Helper()
	root, err := os.MkdirTemp("", "upgrade")
	if err != nil {
		t.Fatal(err)
	}
	old, candidate := buildBinaries(t)
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	plugin, err := testBinary(exe)
	if err != nil {
		t.Fatal(err)
	}
	// The ready and confirm windows are wide by default. The supervisor
	// fails and kills a candidate that misses one, so a fault the candidate
	// had not reached yet is never consumed and the old Warren comes back as
	// if nothing was staged. On a loaded runner the drain, the old Warren's
	// stop and the candidate's start and migration took longer than a 5 s
	// ready window. Tests of the deadlines set short windows explicitly.
	m := &localMesh{t: t, root: root, old: old, candidate: candidate, ready: 60 * time.Second, confirm: 30 * time.Second, probation: 950 * time.Millisecond}
	m.seed = supervisor.Seed{Mesh: "alpha", StateDir: filepath.Join(root, "s"), RuntimeDir: filepath.Join(root, "r"), Token: supervisor.Nonce(),
		Supervisor: plugin, Warren: supervisor.Warren{Current: old}}
	if err := os.MkdirAll(m.seed.StateDir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := supervisor.WriteSeed(m.seed); err != nil {
		t.Fatal(err)
	}
	// The supervisor runs in this process. Its log goes to a file of the
	// mesh's own, not the shared default logger, so the reason it gives for
	// abandoning an attempt can be told apart from the parallel tests'.
	if m.log, err = os.Create(filepath.Join(root, "supervisor.log")); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if t.Failed() {
			if raw, err := os.ReadFile(m.log.Name()); err == nil {
				t.Logf("supervisor logs:\n%s", raw)
			}
			if raw, err := os.ReadFile(supervisor.LogPath(m.seed.StateDir, "warren", "i1")); err == nil {
				t.Logf("Warren logs:\n%s", raw)
			}
			if raw, err := os.ReadFile(supervisor.LogPath(m.seed.StateDir, "warren", "check")); err == nil {
				t.Logf("check logs:\n%s", raw)
			}
		}
		m.stop()
		m.log.Close()
		seed := m.readSeed()
		backend := process.New(seed)
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = backend.Stop(ctx, supervisor.Launch{Binary: seed.Warren.Current, Mesh: seed.Mesh, Nonce: seed.Warren.Launch}, 0)
		if a := seed.Attempt; a != nil {
			_ = backend.Stop(ctx, supervisor.Launch{Binary: a.New, Mesh: seed.Mesh, Nonce: a.Nonce}, 0)
		}
		os.RemoveAll(root)
	})
	return m
}

// patientBackend is the process backend with a Start that does not give up
// on a launch the product's own 5 s start bound gave up on. The process
// backend returns from Start once the launch helper has recorded the
// process, and fails Start if that takes more than 5 s; the supervisor then
// abandons the attempt as "the candidate did not start" and the late
// candidate refuses to run against the changed seed. Both are right for a
// host that cannot start a process in time, and every test here that needs
// a candidate to reach a fault point would fail on a runner too loaded to
// start one in 5 s, whatever the test is about. So Start waits, on the
// condition the product waits for (the launch is recorded, or it has
// exited), for as long as the test safety net allows. Follow-up SUP-1 (the
// fixed 5 s start bound and its misleading "did not start" wording) removes
// the need for this wrapper; drop it when that lands.
type patientBackend struct{ supervisor.Backend }

func (b patientBackend) Start(ctx context.Context, l supervisor.Launch) error {
	err := b.Backend.Start(ctx, l)
	if !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
		return err
	}
	var inspectErr error
	waitErr := testwait.Until(ctx, func() bool {
		p, err := b.Backend.Inspect(ctx, l)
		inspectErr = err
		return err == nil && (p.Running || p.Exit != nil)
	})
	switch {
	case waitErr == nil:
		return nil
	case errors.Is(waitErr, testwait.ErrTimeout):
		return fmt.Errorf("launch not recorded within the test safety net (the product's own 5 s start bound fired first: %w; last Inspect error: %v)", err, inspectErr)
	default:
		return fmt.Errorf("start abandoned by the caller's context while waiting for the launch (the product's own 5 s start bound fired first: %v; last Inspect error: %v): %w", err, inspectErr, waitErr)
	}
}

func (m *localMesh) start() {
	ctx, cancel := context.WithCancel(context.Background())
	m.cancel = cancel
	m.done = make(chan error, 1)
	done := m.done
	cfg := supervisor.Config{ProgramConfig: supervisor.ProgramConfig{Seed: m.readSeed(), Backend: patientBackend{process.New(m.seed)},
		Name: "exec", BackendName: "exec", Version: "test", Log: slog.New(slog.NewTextHandler(m.log, nil))}, ReadyWindow: m.ready, ConfirmWindow: m.confirm, Probation: m.probation,
		CheckTimeout: 30 * time.Second, PromotionFault: m.promotionFault}
	go func() { done <- supervisor.Run(ctx, cfg) }()
}

func (m *localMesh) stop() {
	if m.cancel != nil {
		m.cancel()
		testwait.Recv(m.t, m.done, "the supervisor to stop")
		m.cancel = nil
	}
}

func (m *localMesh) readSeed() supervisor.Seed {
	m.t.Helper()
	seed, err := supervisor.ReadSeed(supervisor.SeedPath(m.seed.StateDir))
	if err != nil {
		m.t.Fatal(err)
	}
	return seed
}

func (m *localMesh) wait(description string, condition func() bool) {
	m.t.Helper()
	// Generous: eleven fault runs share the runner with every other package's
	// tests under -race, and a wait that passes returns as soon as it can.
	m.waitUpTo(testwait.DefaultTimeout, description, condition)
}

func (m *localMesh) waitUpTo(limit time.Duration, description string, condition func() bool) {
	m.t.Helper()
	done := false
	defer func() {
		if !done {
			seed, err := supervisor.ReadSeed(supervisor.SeedPath(m.seed.StateDir))
			m.t.Logf("seed attempt when the wait for %s failed: %+v %v", description, seed.Attempt, err)
		}
	}()
	testwait.ForUpTo(m.t, limit, description, condition)
	done = true
}

// failureReasons are the reasons the supervisor logged for abandoning
// attempts, oldest first.
func (m *localMesh) failureReasons() []string {
	m.t.Helper()
	raw, err := os.ReadFile(m.log.Name())
	if err != nil {
		m.t.Fatal(err)
	}
	var reasons []string
	for _, line := range strings.Split(string(raw), "\n") {
		if !strings.Contains(line, `msg="self-update attempt failed"`) {
			continue
		}
		_, reason, _ := strings.Cut(line, " reason=")
		if unquoted, err := strconv.Unquote(reason); err == nil {
			reason = unquoted
		}
		reasons = append(reasons, reason)
	}
	return reasons
}

func (m *localMesh) api(token string) *supervisor.Client {
	client := supervisor.NewClient(filepath.Join(m.seed.RuntimeDir, "lifecycle.sock"))
	client.Token = token
	return client
}

func (m *localMesh) health() bool {
	client := m.api(m.seed.Token)
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	return client.Do(ctx, http.MethodGet, "health", nil, nil) == nil
}

func (m *localMesh) control(method, path string, body any) ([]byte, error) {
	var raw []byte
	if body != nil {
		raw, _ = json.Marshal(body)
	}
	socket := filepath.Join(m.seed.RuntimeDir, "control.sock")
	transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", socket)
	}}
	defer transport.CloseIdleConnections()
	// A request to Warren waits like every other wait here: for as long as
	// the safety net allows. A private bound shorter than that failed a
	// stage on a loaded runner while the daemon was still handling it.
	client := http.Client{Transport: transport, Timeout: testwait.Timeout()}
	req, _ := http.NewRequest(method, "http://warren/v1/control/"+path, bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, err = io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		return raw, fmt.Errorf("%s: %s", resp.Status, raw)
	}
	return raw, err
}

func (m *localMesh) init() {
	m.t.Helper()
	m.start()
	m.wait("initial handshake", m.health)
	if _, err := m.control(http.MethodPost, "init", map[string]string{"node": "alpha"}); err != nil {
		m.t.Fatal(err)
	}
}

func (m *localMesh) inject(phase, mode string) {
	m.t.Helper()
	if err := os.WriteFile(filepath.Join(m.seed.StateDir, ".fault-"+phase), []byte(mode), 0600); err != nil {
		m.t.Fatal(err)
	}
}

func (m *localMesh) stage() error {
	_, err := m.control(http.MethodPost, "test-self-update", m.candidate)
	return err
}

func (m *localMesh) schema() int {
	db, err := sql.Open("sqlite", filepath.Join(m.seed.StateDir, "warren.db")+"?_pragma=query_only(1)&_pragma=busy_timeout(1000)")
	if err != nil {
		return 0
	}
	defer db.Close()
	var version int
	_ = db.QueryRow("SELECT v FROM meta WHERE k='schema_version'").Scan(&version)
	return version
}

func (m *localMesh) countCoreIntents() int {
	db, err := sql.Open("sqlite", filepath.Join(m.seed.StateDir, "warren.db")+"?_pragma=query_only(1)&_pragma=busy_timeout(1000)")
	if err != nil {
		return -1
	}
	defer db.Close()
	n := -1
	_ = db.QueryRow("SELECT count(*) FROM meta WHERE k='self-update/intent'").Scan(&n)
	return n
}

func TestSelfUpdateFaults(t *testing.T) {
	for _, fault := range []string{"before-intent", "after-intent", "check", "snapshot", "migration", "after-migration", "before-candidate",
		"after-candidate", "bind", "before-confirmation", "after-confirmation"} {
		t.Run(fault, func(t *testing.T) {
			t.Parallel()
			m := meshForUpgrade(t)
			m.init()
			before := m.readSeed().Warren.Launch
			m.inject(fault, "exit")
			err := m.stage()
			if fault != "before-intent" && fault != "after-intent" && err != nil {
				t.Fatal(err)
			}
			m.wait("fault to be consumed", func() bool {
				_, err := os.Stat(filepath.Join(m.seed.StateDir, ".fault-"+fault))
				return errors.Is(err, os.ErrNotExist)
			})
			m.wait("old binary and schema recovered", func() bool {
				s := m.readSeed()
				if fault != "check" && s.Warren.Launch == before {
					return false
				}
				return s.Warren.Current == m.old && s.Attempt == nil && s.Settled == nil &&
					m.schema() == store.SchemaVersion() && m.countCoreIntents() == 0 && m.health()
			})
			s := m.readSeed()
			if s.Warren.Previous != (supervisor.Binary{}) {
				t.Fatal("failed candidate became the predecessor")
			}
		})
	}
}

func TestSupervisorDeadlines(t *testing.T) {
	for _, c := range []struct{ phase, reason string }{
		{"bind", "the candidate was not ready before its ready deadline"},
		{"before-confirmation", "the candidate was not confirmed before its confirm deadline"},
		{"probation", "the candidate stopped responding"},
	} {
		phase := c.phase
		t.Run(phase, func(t *testing.T) {
			t.Parallel()
			m := meshForUpgrade(t)
			// Each case shortens only the window it tests and keeps the
			// others at the wide defaults, so no other deadline can fail the
			// attempt first on a loaded runner.
			switch phase {
			case "bind":
				// The ready window runs from the check through the drain,
				// the old Warren's stop and the candidate's start and
				// migration up to the hang at bind. That took over 5 s on
				// a loaded runner, and the candidate has to reach the hang
				// for the case to test it. Once it hangs, the deadline
				// fires on time whatever the load.
				m.ready = 20 * time.Second
			case "before-confirmation":
				// The confirm window runs from ready to the hang, which is
				// one reply and one store read away. Once it hangs, the
				// deadline fires on time whatever the load.
				m.confirm = 5 * time.Second
			case "probation":
				// No deadline is tested here: the candidate binds, reports
				// ready and confirms within the wide windows, and the
				// SIGSTOP below fails it through missed probes whatever the
				// probation. The probation only has to outlast the steps
				// between the confirmation and the SIGSTOP (a refused
				// rollback, an apply, an inspect), or the candidate is
				// promoted before it hangs. A 0.9 s confirm window failed
				// this case under load; a passing run never waits out the
				// probation, so it costs nothing to make it long.
				m.probation = 2 * time.Minute
			}
			m.init()
			if phase != "probation" {
				m.inject(phase, "hang")
			}
			if err := m.stage(); err != nil {
				t.Fatal(err)
			}
			var attempt string
			m.wait("candidate launch", func() bool {
				a := m.readSeed().Attempt
				if a == nil || !a.Launched {
					return false
				}
				attempt = a.Nonce
				return true
			})
			if phase == "probation" {
				m.wait("durable confirmation", func() bool { a := m.readSeed().Attempt; return a != nil && a.Confirmed })
				if err := m.rollback("", false); err == nil {
					t.Fatal("manual rollback was allowed during probation")
				}
				if _, err := m.control(http.MethodPost, "apply", map[string]any{"objects": []any{
					map[string]any{"kind": "Node", "metadata": map[string]string{"name": "node"}, "spec": map[string]string{"logLevel": "warn"}},
				}}); err != nil {
					t.Fatal(err)
				}

				p, err := process.New(m.seed).Inspect(context.Background(), supervisor.Launch{Binary: m.candidate, Mesh: m.seed.Mesh, Nonce: attempt})
				if err != nil || !p.Running {
					t.Fatalf("candidate is not running: %+v %v", p, err)
				}
				if err := syscall.Kill(p.PID, syscall.SIGSTOP); err != nil {
					t.Fatal(err)
				}
			}
			if phase != "probation" {
				// The hang was reached, so the deadline under test is what
				// ends the attempt, not an earlier one.
				m.wait("fault to be reached", func() bool {
					_, err := os.Stat(filepath.Join(m.seed.StateDir, ".fault-"+phase))
					return errors.Is(err, os.ErrNotExist)
				})
			}
			m.wait("supervisor killed hung candidate", func() bool {
				s := m.readSeed()
				return s.Attempt == nil && s.Settled == nil && s.Warren.Current == m.old && m.schema() == store.SchemaVersion() && m.health()
			})
			if reasons := m.failureReasons(); len(reasons) != 1 || !strings.HasPrefix(reasons[0], c.reason) {
				t.Fatalf("attempt failed for %q, want %q", reasons, c.reason)
			}
			p, err := process.New(m.seed).Inspect(context.Background(), supervisor.Launch{Binary: m.candidate, Mesh: m.seed.Mesh, Nonce: attempt})
			if err != nil || p.Running {
				t.Fatalf("candidate survived: %+v %v", p, err)
			}
			// Only the live launch keeps records once the attempt settled.
			m.wait("only the live launch's records", func() bool {
				live := m.readSeed().Warren.Launch
				entries, err := os.ReadDir(filepath.Join(m.seed.StateDir, "exec-launches"))
				if err != nil {
					t.Fatal(err)
				}
				for _, e := range entries {
					if !strings.HasPrefix(e.Name(), live+".") {
						return false
					}
				}
				return true
			})
			if phase == "probation" {
				out, err := m.control(http.MethodGet, "objects?kind=Node", nil)
				if err != nil || !bytes.Contains(out, []byte(`"warn"`)) {
					t.Fatalf("probation write was lost: %s %v", out, err)
				}
			}
		})
	}
}

func TestPromotionRestartAndRollback(t *testing.T) {
	for _, crash := range []string{"before", "after"} {
		t.Run(crash, func(t *testing.T) {
			t.Parallel()
			m := meshForUpgrade(t)
			crashed := errors.New("test supervisor crash")
			m.promotionFault = func(point string) error {
				if crash == point {
					return crashed
				}
				return nil
			}
			m.init()
			if err := m.stage(); err != nil {
				t.Fatal(err)
			}
			// The whole update runs before promotion: the check, the drain,
			// the candidate's start and migration, ready, confirmation and
			// probation. Its ready step alone took over 5 s on a loaded
			// runner, which the default timeout covers many times over.
			if err, _ := testwait.Recv(t, m.done, "the supervisor to reach promotion"); !errors.Is(err, crashed) {
				t.Fatalf("unexpected supervisor exit: %v", err)
			}
			m.cancel = nil
			s := m.readSeed()
			if crash == "before" && (s.Attempt == nil || s.Attempt.Phase != supervisor.PhaseProbation || s.Warren.Current != m.old) {
				t.Fatalf("pre-promotion state %+v", s)
			}
			if crash == "after" && (s.Attempt != nil || s.Settled == nil || s.Warren.Current != m.candidate) {
				t.Fatalf("post-promotion state %+v", s)
			}
			nonce := s.Warren.Launch
			snapshot := ""
			if s.Attempt != nil {
				nonce, snapshot = s.Attempt.Nonce, s.Attempt.Snapshot
			}
			if s.Settled != nil {
				snapshot = s.Settled.Snapshot
			}
			m.promotionFault = nil
			m.start()
			m.wait("promoted candidate adopted", func() bool {
				s := m.readSeed()
				return s.Attempt == nil && s.Settled == nil && s.Warren.Current == m.candidate && s.Warren.Launch == nonce && m.schema() == store.SchemaVersion()+1 && m.health()
			})
			// A local commit after the snapshot survives the restore and journal replay.
			if _, err := m.control(http.MethodPost, "apply", map[string]any{"objects": []any{
				map[string]any{"kind": "Node", "metadata": map[string]string{"name": "node"}, "spec": map[string]string{"logLevel": "warn"}},
			}}); err != nil {
				t.Fatal(err)
			}
			if err := m.rollback(snapshot, true); err != nil {
				t.Fatal(err)
			}
			m.wait("manual rollback to previous binary", func() bool {
				s := m.readSeed()
				return s.Attempt == nil && s.Settled == nil && s.Warren.Current == m.old && s.Warren.Schema == store.SchemaVersion() && m.schema() == store.SchemaVersion() && m.health()
			})
			out, err := m.control(http.MethodGet, "objects?kind=Node", nil)
			if err != nil || !bytes.Contains(out, []byte(`"warn"`)) {
				t.Fatalf("later commit was lost: %s %v", out, err)
			}
			out, err = m.control(http.MethodGet, "objects?kind=Program&name=warren", nil)
			if err != nil || !bytes.Contains(out, []byte(strconv.Quote(m.candidate.Path))) {
				t.Fatalf("rollback reversed committed self Program: %s %v", out, err)
			}
		})
	}
}

func (m *localMesh) rollback(snapshot string, previous bool) error {
	c := m.api(m.seed.Token)
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	return c.Do(ctx, http.MethodPost, "rollback", supervisor.Rollback{Snapshot: snapshot, Previous: previous}, nil)
}

func TestRejectedIntentAborts(t *testing.T) {
	m := meshForUpgrade(t)
	m.init()
	// An open switch lock makes the supervisor refuse the intent after the
	// daemon journaled it, like a lost post.
	lock, err := os.OpenFile(supervisor.SwitchLockPath(m.seed.StateDir), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	if err := fsutil.TryLock(lock); err != nil {
		t.Fatal(err)
	}
	if err := m.stage(); err == nil {
		t.Fatal("intent was accepted during a supervisor switch")
	}
	if n := m.countCoreIntents(); n != 0 {
		t.Fatalf("%d unmatched intents remain journaled", n)
	}
	db, err := sql.Open("sqlite", filepath.Join(m.seed.StateDir, "warren.db")+"?_pragma=query_only(1)&_pragma=busy_timeout(1000)")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var open int
	if err := db.QueryRow(`SELECT count(*) FROM guards WHERE state NOT IN ('promoted','confirmed','rolled-back','failed','aborted')`).Scan(&open); err != nil || open != 0 {
		t.Fatalf("guard stayed open after the lost intent: %d %v", open, err)
	}
}

// A supervisor that restarts in the middle of an attempt resumes from the
// seed: the update either completes or rolls back, never wedges.
func TestSupervisorRestartMidAttempt(t *testing.T) {
	for _, c := range []struct{ phase, fault string }{
		{supervisor.PhaseIntent, "check"},
		{supervisor.PhaseChecked, "snapshot"},
		{supervisor.PhaseMigrating, "after-migration"},
		{supervisor.PhaseReady, "before-confirmation"},
	} {
		t.Run(c.phase, func(t *testing.T) {
			t.Parallel()
			m := meshForUpgrade(t)
			// The attempt must still be in its phase when the test stops
			// the supervisor, so the windows cover reaching the hang on a
			// loaded runner; a 4 s ready window did not always. After the
			// restart the hung candidate is failed when its window runs
			// out, which the 60 s wait covers.
			m.ready, m.confirm = 20*time.Second, 20*time.Second
			m.init()
			m.inject(c.fault, "hang")
			if err := m.stage(); err != nil {
				t.Fatal(err)
			}
			// The supervisor moves a ready candidate on to probation once
			// a probe answers, on its next tick, without waiting for the
			// confirmation. The candidate, hung before it confirms, is then
			// still the ready one the case is about, so either phase will
			// do, unconfirmed. A test that waited for ready alone could miss
			// that tick-long phase or see it end before the stop.
			inPhase := func(a *supervisor.Attempt) bool {
				if a == nil || (c.phase != supervisor.PhaseIntent && !a.Launched) {
					return false
				}
				if c.phase == supervisor.PhaseReady {
					return (a.Phase == supervisor.PhaseReady || a.Phase == supervisor.PhaseProbation) && !a.Confirmed
				}
				return a.Phase == c.phase
			}
			m.wait("phase "+c.phase, func() bool { return inPhase(m.readSeed().Attempt) })
			m.wait("fault to be reached", func() bool {
				_, err := os.Stat(filepath.Join(m.seed.StateDir, ".fault-"+c.fault))
				return errors.Is(err, os.ErrNotExist)
			})
			m.stop()
			if a := m.readSeed().Attempt; !inPhase(a) {
				t.Fatalf("stopping the supervisor changed the phase: %+v", a)
			}
			m.start()
			m.wait("attempt to settle after the supervisor restart", func() bool {
				s := m.readSeed()
				if s.Attempt != nil || s.Settled != nil || !m.health() {
					return false
				}
				switch s.Warren.Current {
				case m.old:
					return c.phase != supervisor.PhaseIntent && m.schema() == store.SchemaVersion() && m.countCoreIntents() == 0
				case m.candidate:
					return m.schema() == store.SchemaVersion()+1
				}
				return false
			})
		})
	}
}
