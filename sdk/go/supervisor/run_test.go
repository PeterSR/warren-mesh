package supervisor

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

type fakeBackend struct {
	mu      sync.Mutex
	starts  int
	started chan struct{}
	// blockStart makes Start wait for its context, as a slow launch would.
	blockStart bool
	running    bool
}

func (b *fakeBackend) Start(ctx context.Context, l Launch) error {
	b.mu.Lock()
	b.starts++
	n := b.starts
	b.mu.Unlock()
	if b.started != nil && n == 1 {
		close(b.started)
	}
	if b.blockStart {
		<-ctx.Done()
		return ctx.Err()
	}
	return nil
}

func (b *fakeBackend) Inspect(context.Context, Launch) (Process, error) {
	return Process{Running: b.running}, nil
}

func (b *fakeBackend) Stop(context.Context, Launch, time.Duration) error { return nil }

func (b *fakeBackend) count() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.starts
}

func testSeed(t *testing.T) Seed {
	t.Helper()
	root, err := os.MkdirTemp("", "sup")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(root) })
	bin := func(name string) Binary {
		path := filepath.Join(root, name)
		if err := os.WriteFile(path, []byte(name), 0o700); err != nil {
			t.Fatal(err)
		}
		sum, err := fsutil.SHA256File(path)
		if err != nil {
			t.Fatal(err)
		}
		return Binary{Path: path, SHA256: sum}
	}
	seed := Seed{Mesh: "alpha", StateDir: filepath.Join(root, "s"), RuntimeDir: filepath.Join(root, "r"), Token: Nonce(),
		Supervisor: bin("sup"), Warren: Warren{Current: bin("old"), Launch: Nonce()}}
	if err := os.MkdirAll(seed.StateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	return seed
}

func startRun(t *testing.T, seed Seed, backend Backend, mod func(*Config)) (cancel func(), done chan error) {
	t.Helper()
	if err := WriteSeed(seed); err != nil {
		t.Fatal(err)
	}
	cfg := Config{ProgramConfig: ProgramConfig{Seed: seed, Backend: backend, Name: "test", BackendName: "fake", Version: "t"}}
	if mod != nil {
		mod(&cfg)
	}
	ctx, c := context.WithCancel(context.Background())
	done = make(chan error, 1)
	go func() { done <- Run(ctx, cfg) }()
	t.Cleanup(c)
	return c, done
}

func TestWarrenRestartBacksOff(t *testing.T) {
	seed := testSeed(t)
	backend := &fakeBackend{}
	clock := newTestClock()
	cancel, done := startRun(t, seed, backend, func(c *Config) { c.Now = clock.Now })
	// The loop starts Warren, which is not running, and relaunches it as the
	// clock allows: the first launch at once, then a doubling delay after
	// each. Nothing here depends on how long a pass takes.
	testwait.For(t, "the first launch", func() bool { return backend.count() >= 1 })
	before := backend.count()
	for step := 1; step <= 4; step++ {
		// Inside the delay, the loop passes by (the clock is read by every
		// pass) and relaunches nothing.
		seen := clock.Calls()
		testwait.For(t, "passes inside the backoff", func() bool { return clock.Calls() >= seen+6 })
		if n := backend.count(); n != before {
			t.Fatalf("step %d: %d launches, want %d inside the backoff", step, n, before)
		}
		// Past it, exactly one more.
		clock.Advance(30 * time.Second)
		testwait.For(t, "the relaunch once the backoff has passed", func() bool { return backend.count() > before })
		before = backend.count()
	}
	begin := time.Now()
	cancel()
	testwait.Closed(t, done, "stop during backoff")
	if time.Since(begin) > 2*time.Second {
		t.Fatal("stop was slow during backoff")
	}
}

func TestShutdownWhileStartingCandidateKeepsPhase(t *testing.T) {
	seed := testSeed(t)
	cand := Binary{Path: seed.Supervisor.Path, SHA256: seed.Supervisor.SHA256}
	now := time.Now()
	seed.Attempt = &Attempt{Digest: "sha256:" + hex64(), Old: seed.Warren.Current, OldNonce: seed.Warren.Launch,
		New: cand, Nonce: Nonce(), Phase: PhaseChecked, CheckedAt: now, ReadyDeadline: now.Add(time.Hour)}
	backend := &fakeBackend{blockStart: true, started: make(chan struct{}), running: true}
	cancel, done := startRun(t, seed, backend, nil)
	testwait.Closed(t, backend.started, "the candidate to start")
	cancel()
	if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
		t.Logf("run: %v", err)
	}
	got, err := ReadSeed(SeedPath(seed.StateDir))
	if err != nil {
		t.Fatal(err)
	}
	if got.Attempt == nil || got.Attempt.Phase != PhaseChecked || !got.Attempt.Launched {
		t.Fatalf("shutdown failed the attempt: %+v", got.Attempt)
	}
}

func hex64() string {
	const h = "0123456789abcdef"
	b := make([]byte, 64)
	for i := range b {
		b[i] = h[i%16]
	}
	return string(b)
}

func TestCheckFailsWithoutOldJournalInfo(t *testing.T) {
	for name, script := range map[string]string{"error": "#!/bin/sh\nexit 3\n", "bad json": "#!/bin/sh\necho nope\n"} {
		t.Run(name, func(t *testing.T) {
			seed := testSeed(t)
			if err := os.WriteFile(seed.Warren.Current.Path, []byte(script), 0o700); err != nil {
				t.Fatal(err)
			}
			sum, err := fsutil.SHA256File(seed.Warren.Current.Path)
			if err != nil {
				t.Fatal(err)
			}
			seed.Warren.Current.SHA256 = sum
			// A candidate that would pass the check if it ran.
			cand := filepath.Join(filepath.Dir(seed.Warren.Current.Path), "cand")
			if err := os.WriteFile(cand, []byte("#!/bin/sh\nexit 0\n"), 0o700); err != nil {
				t.Fatal(err)
			}
			csum, _ := fsutil.SHA256File(cand)
			r := &runner{cfg: Config{ProgramConfig: ProgramConfig{Seed: seed}, CheckTimeout: 5 * time.Second}, seed: seed}
			err = r.check(context.Background(), Binary{Path: cand, SHA256: csum}, "db", "journal", false)
			if err == nil || !strings.Contains(err.Error(), "journal compatibility is unknown") {
				t.Fatalf("check proceeded without the old journal info: %v", err)
			}
		})
	}
}

// Install holds supervisor.lock while it writes the seed, and a supervisor
// that is exiting holds it until it is gone. A supervisor started meanwhile
// (by a boot entry that sees the new seed) waits for the lock instead of
// exiting with ErrLocked.
func TestRunWaitsForSupervisorLock(t *testing.T) {
	seed := testSeed(t)
	held, err := fsutil.TryLockFile(filepath.Join(seed.StateDir, "supervisor.lock"))
	if err != nil {
		t.Fatal(err)
	}
	backend := &fakeBackend{started: make(chan struct{})}
	_, done := startRun(t, seed, backend, nil)
	time.Sleep(300 * time.Millisecond) // testwait:ok the lock stays held while Run starts
	select {
	case err := <-done:
		t.Fatalf("run gave up on a held lock: %v", err)
	default:
	}
	if backend.count() != 0 {
		t.Fatal("run started Warren without the lock")
	}
	held.Close()
	testwait.Closed(t, backend.started, "Warren to start once the lock is free")
}

// The base above the mesh's runtime directory may be a /tmp fallback that
// another user made first: Run refuses one that is not private, and makes
// nothing in it.
func TestRunRefusesSharedRuntimeBase(t *testing.T) {
	seed := testSeed(t)
	base := filepath.Join(filepath.Dir(seed.StateDir), "base")
	if err := os.Mkdir(base, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(base, 0o755); err != nil {
		t.Fatal(err)
	}
	seed.RuntimeDir = filepath.Join(base, "alpha")
	_, done := startRun(t, seed, &fakeBackend{}, nil)
	err, _ := testwait.Recv(t, done, "run refuses the runtime base")
	if err == nil || !strings.Contains(err.Error(), "runtime directory") {
		t.Fatalf("run under a runtime base open to others: %v", err)
	}
	if _, err := os.Lstat(seed.RuntimeDir); err == nil {
		t.Error("the mesh's runtime directory was made in the shared base")
	}
}
