package supervisor

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

func logNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

// The logs of instances that no longer run are kept to logKeep of them and
// logKeepBytes in all, the oldest deleted first. Running instances' logs
// and other files are never touched.
func TestPruneLogs(t *testing.T) {
	state := t.TempDir()
	dir := filepath.Join(state, "logs", "app")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	// Sparse files: the sizes count without taking space.
	write := func(name string, size int64) {
		f, err := os.Create(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		if err := f.Truncate(size); err != nil {
			t.Fatal(err)
		}
		f.Close()
	}
	for i := 1; i <= 50; i++ {
		write(fmt.Sprintf("i%d.log", i), 100)
	}
	write("i51.log", 1<<30) // running, larger than every bound
	write("check.log", 100)
	write("i007.log", 100)
	write("notes.txt", 100)
	live := map[string]*instance{"i51": {}}
	if err := pruneLogs(state, "app", live); err != nil {
		t.Fatal(err)
	}
	want := []string{"check.log", "i007.log", "i51.log", "notes.txt"}
	for i := 50 - logKeep + 1; i <= 50; i++ {
		want = append(want, fmt.Sprintf("i%d.log", i))
	}
	got := logNames(t, dir)
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("after pruning by count:\ngot  %v\nwant %v", got, want)
	}
	// By size: the newest that fit in logKeepBytes stay, and nothing older.
	write("i52.log", logKeepBytes/2)
	write("i53.log", 10)
	write("i54.log", logKeepBytes/2)
	if err := pruneLogs(state, "app", live); err != nil {
		t.Fatal(err)
	}
	got = logNames(t, dir)
	slices.Sort(got)
	want = []string{"check.log", "i007.log", "i51.log", "i53.log", "i54.log", "notes.txt"}
	if !slices.Equal(got, want) {
		t.Fatalf("after pruning by size:\ngot  %v\nwant %v", got, want)
	}
	// The newest is kept even alone over logKeepBytes: the older go.
	write("i55.log", logKeepBytes+1)
	if err := pruneLogs(state, "app", live); err != nil {
		t.Fatal(err)
	}
	got = logNames(t, dir)
	slices.Sort(got)
	want = []string{"check.log", "i007.log", "i51.log", "i55.log", "notes.txt"}
	if !slices.Equal(got, want) {
		t.Fatalf("after pruning past a large newest log:\ngot  %v\nwant %v", got, want)
	}
	if err := pruneLogs(state, "none", nil); err != nil {
		t.Fatalf("a program without logs: %v", err)
	}
}

// A removed Program's logs are pruned once its processes have stopped,
// including the logs of the instances that ran at its last prune.
func TestRemovedProgramLogsArePruned(t *testing.T) {
	seed := testSeed(t)
	seed.StateDir = t.TempDir()
	dir := filepath.Join(seed.StateDir, "logs", "app")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= logKeep+1; i++ {
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("i%d.log", i)), []byte("x\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	backend := &runningBackend{started: map[string]bool{"app": true}}
	p, err := openPrograms(ProgramConfig{Seed: seed, Backend: backend, Log: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.stopsWG.Wait)
	// The newest instance still runs, and the logs were pruned with it
	// live, so logKeep+1 are on disk.
	last := fmt.Sprintf("i%d", logKeep+1)
	p.states["app"] = &programState{Next: logKeep + 1, Digest: "sha256:" + strings.Repeat("a", 64), Current: last,
		Processes: map[string]*instance{last: {Launch: Launch{Program: "app", Instance: last, Nonce: Nonce()}}}}
	p.pruned = map[string]uint64{"app": logKeep + 1}
	testwait.For(t, "the removed program's process to stop", func() bool {
		if _, err := p.reconcile(context.Background(), nil, Desired{}); err != nil {
			t.Fatal(err)
		}
		return len(p.states["app"].Processes) == 0
	})
	if n := len(logNames(t, dir)); n != logKeep {
		t.Fatalf("%d logs after the removed program stopped, want %d", n, logKeep)
	}
}

// A crash loop leaves one log per instance: a pass prunes them.
func TestReconcilePrunesLogs(t *testing.T) {
	seed := testSeed(t)
	seed.StateDir = t.TempDir()
	dir := filepath.Join(seed.StateDir, "logs", "app")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 40; i++ {
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("i%d.log", i)), []byte("x\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	backend := &runningBackend{started: map[string]bool{}}
	p, err := openPrograms(ProgramConfig{Seed: seed, Backend: backend, Log: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	digest := "sha256:" + strings.Repeat("a", 64)
	p.states["app"] = &programState{Next: 40, Digest: digest, Processes: map[string]*instance{}}
	off := false
	desired := Desired{Programs: []Program{{Name: "app", Digest: digest, Binary: seed.Supervisor, Spec: ProgramSpec{Enabled: &off}}}}
	if _, err := p.reconcile(context.Background(), nil, desired); err != nil {
		t.Fatal(err)
	}
	if n := len(logNames(t, dir)); n != logKeep {
		t.Fatalf("%d logs after a pass, want %d", n, logKeep)
	}
}

// The log of a running instance is truncated when it grows past the limit,
// with a line that says so, and goes on with the newest records.
func TestRecordLogsTruncates(t *testing.T) {
	old := liveLogLimit
	liveLogLimit = 4096
	t.Cleanup(func() { liveLogLimit = old })
	path := filepath.Join(t.TempDir(), "i1.log")
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var in strings.Builder
	for i := 0; i < 1000; i++ {
		fmt.Fprintf(&in, "line %d\n", i)
	}
	if err := RecordLogs(f, strings.NewReader(in.String())); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if int64(len(raw)) > liveLogLimit {
		t.Fatalf("the log is %d bytes, over the %d limit", len(raw), liveLogLimit)
	}
	text := string(raw)
	if !strings.Contains(text, "was truncated") || !strings.HasSuffix(text, "\tline 999\n") {
		t.Fatalf("log after truncation:\n%s", text)
	}
}
