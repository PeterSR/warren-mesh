package keyeddirs

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func mk(t *testing.T, s *Set, name string) {
	t.Helper()
	if err := os.MkdirAll(s.Path(name), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(s.Path(name), "data"), []byte(name), 0o600); err != nil {
		t.Fatal(err)
	}
}

func exists(path string) bool {
	_, err := os.Lstat(path)
	return err == nil
}

func names(t *testing.T, s *Set) []string {
	t.Helper()
	ents, err := os.ReadDir(s.Root())
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range ents {
		out = append(out, e.Name())
	}
	return out
}

func alive(ids ...string) func(string) bool {
	return func(h string) bool {
		for _, id := range ids {
			if id == h {
				return true
			}
		}
		return false
	}
}

func TestRetireWaitsForHoldersThenRemoves(t *testing.T) {
	s := New(t.TempDir())
	mk(t, s, "chat")
	if err := s.Retire("chat", []string{"i1/a", "i2/b"}); err != nil {
		t.Fatal(err)
	}
	if exists(s.Path("chat")) {
		t.Fatal("the directory kept its name")
	}
	if !exists(filepath.Join(s.Root(), ".deleted-chat-1", "data")) || !exists(filepath.Join(s.Root(), ".deleted-chat-1.wait")) {
		t.Fatalf("retired directory or wait file missing: %v", names(t, s))
	}
	if err := s.Sweep(alive("i2/b"), nil); err != nil {
		t.Fatal(err)
	}
	if !exists(filepath.Join(s.Root(), ".deleted-chat-1")) {
		t.Fatal("removed while a holder still ran")
	}
	if err := s.Sweep(alive(), nil); err != nil {
		t.Fatal(err)
	}
	if got := names(t, s); len(got) != 0 {
		t.Fatalf("left behind: %v", got)
	}
}

func TestRetireWithNoHoldersGoesAtTheNextSweep(t *testing.T) {
	s := New(t.TempDir())
	mk(t, s, "chat")
	if err := s.Retire("chat", nil); err != nil {
		t.Fatal(err)
	}
	if err := s.Sweep(nil, nil); err != nil {
		t.Fatal(err)
	}
	if got := names(t, s); len(got) != 0 {
		t.Fatalf("left behind: %v", got)
	}
}

func TestRetireOfMissingDirectoryIsNothing(t *testing.T) {
	s := New(t.TempDir())
	if err := s.Retire("chat", []string{"x"}); err != nil {
		t.Fatal(err)
	}
	if got := names(t, s); len(got) != 0 {
		t.Fatalf("made %v", got)
	}
	if err := New(filepath.Join(t.TempDir(), "absent")).Sweep(nil, nil); err != nil {
		t.Fatalf("sweep of a missing root: %v", err)
	}
}

func TestRetireRefusesBadNames(t *testing.T) {
	s := New(t.TempDir())
	for _, n := range []string{"", ".", "..", "a/b", ".deleted-x-1", `a\b`, "a/../b"} {
		if err := s.Retire(n, nil); err == nil {
			t.Errorf("Retire(%q) succeeded", n)
		}
	}
}

func TestReaddedNameDoesNotHoldBackTheSweep(t *testing.T) {
	s := New(t.TempDir())
	mk(t, s, "chat")
	if err := s.Retire("chat", []string{"i1/old"}); err != nil {
		t.Fatal(err)
	}
	// The name comes back, with a new directory and new holders.
	mk(t, s, "chat")
	if err := s.Sweep(alive("i1/new"), func(string) bool { return true }); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(filepath.Join(s.Path("chat"), "data")); string(b) != "chat" {
		t.Fatal("the new directory was touched")
	}
	if exists(filepath.Join(s.Root(), ".deleted-chat-1")) || exists(filepath.Join(s.Root(), ".deleted-chat-1.wait")) {
		t.Fatalf("the old one was held back by the new holder: %v", names(t, s))
	}
}

func TestSecondRetireOfTheSameNameGetsItsOwnCounter(t *testing.T) {
	s := New(t.TempDir())
	mk(t, s, "chat")
	if err := s.Retire("chat", []string{"i1/a"}); err != nil {
		t.Fatal(err)
	}
	mk(t, s, "chat")
	if err := s.Retire("chat", []string{"i1/b"}); err != nil {
		t.Fatal(err)
	}
	for _, n := range []string{".deleted-chat-1", ".deleted-chat-2"} {
		if !exists(filepath.Join(s.Root(), n)) {
			t.Fatalf("%s missing: %v", n, names(t, s))
		}
	}
	if err := s.Sweep(alive("i1/b"), nil); err != nil {
		t.Fatal(err)
	}
	if exists(filepath.Join(s.Root(), ".deleted-chat-1")) || !exists(filepath.Join(s.Root(), ".deleted-chat-2")) {
		t.Fatalf("each directory must follow its own holders: %v", names(t, s))
	}
}

func TestFailedRenameIsRetried(t *testing.T) {
	s := New(t.TempDir())
	mk(t, s, "chat")
	fail := true
	s.rename = func(a, b string) error {
		if fail {
			return errors.New("file in use")
		}
		return os.Rename(a, b)
	}
	if err := s.Retire("chat", nil); err != nil {
		t.Fatalf("a failed move is the sweep's to retry: %v", err)
	}
	if !exists(s.Path("chat")) || !exists(filepath.Join(s.Root(), ".deleted-chat-1.wait")) {
		t.Fatalf("the intent was not recorded: %v", names(t, s))
	}
	if err := s.Sweep(nil, nil); err == nil {
		t.Fatal("the failed retry was not reported")
	}
	if !exists(s.Path("chat")) {
		t.Fatal("the directory went with the move failing")
	}
	fail = false
	if err := s.Sweep(nil, nil); err != nil {
		t.Fatal(err)
	}
	if got := names(t, s); len(got) != 0 {
		t.Fatalf("left behind: %v", got)
	}
}

func TestPendingRetireIsDroppedWhenTheNameIsWanted(t *testing.T) {
	s := New(t.TempDir())
	mk(t, s, "chat")
	s.rename = func(a, b string) error { return errors.New("file in use") }
	if err := s.Retire("chat", []string{"i1/a"}); err != nil {
		t.Fatal(err)
	}
	s.rename = os.Rename
	if err := s.Sweep(alive(), func(n string) bool { return n == "chat" }); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(filepath.Join(s.Path("chat"), "data")); string(b) != "chat" {
		t.Fatal("a wanted directory was moved from under its program")
	}
	if got := names(t, s); len(got) != 1 || got[0] != "chat" {
		t.Fatalf("the wait file stayed: %v", got)
	}
	// Not wanted any more and retired again: it goes as a fresh retire.
	if err := s.Retire("chat", nil); err != nil {
		t.Fatal(err)
	}
	if err := s.Sweep(alive(), func(string) bool { return false }); err != nil {
		t.Fatal(err)
	}
	if got := names(t, s); len(got) != 0 {
		t.Fatalf("left behind: %v", got)
	}
}

func TestCrashBetweenWaitFileAndRenameIsFinished(t *testing.T) {
	s := New(t.TempDir())
	mk(t, s, "chat")
	s.rename = func(a, b string) error { return errors.New("crash") }
	_ = s.Retire("chat", []string{"i1/a"})
	// A new process: the wait file is all that is known.
	s2 := New(s.Root())
	if err := s2.Sweep(alive("i1/a"), nil); err != nil {
		t.Fatal(err)
	}
	if exists(s.Path("chat")) || !exists(filepath.Join(s.Root(), ".deleted-chat-1", "data")) {
		t.Fatalf("not moved: %v", names(t, s))
	}
	if err := s2.Sweep(alive(), nil); err != nil {
		t.Fatal(err)
	}
	if got := names(t, s); len(got) != 0 {
		t.Fatalf("left behind: %v", got)
	}
}

func TestCrashBetweenRenameAndSweepIsFinished(t *testing.T) {
	s := New(t.TempDir())
	mk(t, s, "chat")
	if err := s.Retire("chat", []string{"i1/a"}); err != nil {
		t.Fatal(err)
	}
	s2 := New(s.Root())
	if err := s2.Sweep(alive("i1/a"), nil); err != nil || !exists(filepath.Join(s.Root(), ".deleted-chat-1")) {
		t.Fatalf("a restart forgot the holders: %v %v", err, names(t, s))
	}
	if err := s2.Sweep(alive(), nil); err != nil {
		t.Fatal(err)
	}
	if got := names(t, s); len(got) != 0 {
		t.Fatalf("left behind: %v", got)
	}
}

func TestWaitFileWithNoDirectoryIsDropped(t *testing.T) {
	s := New(t.TempDir())
	mk(t, s, "chat")
	if err := s.Retire("chat", []string{"i1/a"}); err != nil {
		t.Fatal(err)
	}
	// The directory was removed but the crash came before the wait file went.
	if err := os.RemoveAll(filepath.Join(s.Root(), ".deleted-chat-1")); err != nil {
		t.Fatal(err)
	}
	if err := s.Sweep(alive("i1/a"), nil); err != nil {
		t.Fatal(err)
	}
	if got := names(t, s); len(got) != 0 {
		t.Fatalf("left behind: %v", got)
	}
}

func TestSweepNeverFollowsASymlink(t *testing.T) {
	s := New(t.TempDir())
	outside := t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, "keep"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, s.Path("chat")); err != nil {
		t.Skip("no symlinks:", err)
	}
	if err := s.Retire("chat", nil); err != nil {
		t.Fatal(err)
	}
	if err := s.Sweep(nil, nil); err != nil {
		t.Fatal(err)
	}
	if !exists(filepath.Join(outside, "keep")) {
		t.Fatal("the sweep removed what a link pointed to")
	}
}

// A name retired again while its move is still pending keeps the holders of
// both retirements, in one wait file.
func TestRetireAgainMergesHolders(t *testing.T) {
	s := New(t.TempDir())
	mk(t, s, "chat")
	s.rename = func(a, b string) error { return errors.New("file in use") }
	if err := s.Retire("chat", []string{"i1/a"}); err != nil {
		t.Fatal(err)
	}
	if err := s.Retire("chat", []string{"i2/b"}); err != nil {
		t.Fatal(err)
	}
	waits := 0
	for _, n := range names(t, s) {
		if strings.HasSuffix(n, ".wait") {
			waits++
		}
	}
	if waits != 1 {
		t.Fatalf("%d wait files: %v", waits, names(t, s))
	}
	s.rename = os.Rename
	if err := s.Sweep(alive("i2/b"), nil); err != nil {
		t.Fatal(err)
	}
	if !exists(filepath.Join(s.Root(), ".deleted-chat-1", "data")) {
		t.Fatalf("the second retirement's holder was lost: %v", names(t, s))
	}
	if err := s.Sweep(alive(), nil); err != nil {
		t.Fatal(err)
	}
	if got := names(t, s); len(got) != 0 {
		t.Fatalf("left behind: %v", got)
	}
}
