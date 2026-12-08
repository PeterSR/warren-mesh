package fsutil

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

func TestLockWaitsForTheHolderAndThenTakesIt(t *testing.T) {
	p := filepath.Join(t.TempDir(), "l")
	held, err := TryLockPath(p)
	if err != nil {
		t.Fatal(err)
	}
	got := make(chan func(), 1)
	go func() {
		unlock, err := Lock(context.Background(), p)
		if err != nil {
			t.Error(err)
			close(got)
			return
		}
		got <- unlock
	}()
	time.Sleep(200 * time.Millisecond) // testwait:ok the holder keeps the lock while the waiter polls
	if len(got) > 0 {
		t.Fatal("the lock was taken while another holder had it")
	}
	held()
	unlock, _ := testwait.Recv(t, got, "the waiter to take the freed lock")
	if unlock == nil {
		t.Fatal("no unlock")
	}
	if _, err := TryLockPath(p); !errors.Is(err, ErrLocked) {
		t.Fatalf("a second holder got in: %v", err)
	}
	unlock()
	unlock() // idempotent
	again, err := TryLockPath(p)
	if err != nil {
		t.Fatalf("lock not released: %v", err)
	}
	again()
}

func TestLockStopsWaitingWhenTheContextEnds(t *testing.T) {
	p := filepath.Join(t.TempDir(), "l")
	held, err := TryLockPath(p)
	if err != nil {
		t.Fatal(err)
	}
	defer held()
	t.Run("canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		res := make(chan error, 1)
		go func() { _, err := Lock(ctx, p); res <- err }()
		cancel()
		err, _ := testwait.Recv(t, res, "Lock to return after cancel")
		if !errors.Is(err, ErrLocked) || !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want ErrLocked and context.Canceled", err)
		}
	})
	t.Run("deadline", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		res := make(chan error, 1)
		go func() { _, err := Lock(ctx, p); res <- err }()
		err, _ := testwait.Recv(t, res, "Lock to return at its deadline")
		if !errors.Is(err, ErrLocked) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err = %v, want ErrLocked and context.DeadlineExceeded", err)
		}
	})
	t.Run("already done", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, err := Lock(ctx, p); !errors.Is(err, ErrLocked) {
			t.Fatalf("err = %v, want ErrLocked", err)
		}
	})
}

func TestLockFreeLockIsTakenEvenWithADoneContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	unlock, err := Lock(ctx, filepath.Join(t.TempDir(), "l"))
	if err != nil {
		t.Fatalf("a free lock was refused for a done context: %v", err)
	}
	unlock()
}

func TestLockRefusesWhatIsNotARegularFile(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlinks need privileges on Windows")
	}
	dir := t.TempDir()
	target := filepath.Join(dir, "target")
	if err := os.WriteFile(target, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	for name, p := range map[string]string{"symlink": link, "directory": dir} {
		if _, err := TryLockPath(p); !errors.Is(err, ErrNotRegular) {
			t.Errorf("%s: TryLockPath err = %v, want ErrNotRegular", name, err)
		}
		if _, err := Lock(context.Background(), p); !errors.Is(err, ErrNotRegular) {
			t.Errorf("%s: Lock err = %v, want ErrNotRegular", name, err)
		}
	}
}

// A holder that unlinks its lock file while it holds it must not let two
// holders in: a waiter that opened the old file wins its lock when it is
// released, finds the path no longer names that file, and takes the lock on
// the file the path names now, which another holder has.
func TestLockFileUnlinkedWhileHeldAdmitsOneHolder(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("a lock file that is open cannot be unlinked")
	}
	p := filepath.Join(t.TempDir(), "l")
	first, err := TryLockPath(p)
	if err != nil {
		t.Fatal(err)
	}
	got := make(chan func(), 1)
	go func() {
		unlock, err := Lock(context.Background(), p)
		if err != nil {
			t.Error(err)
			close(got)
			return
		}
		got <- unlock
	}()
	time.Sleep(100 * time.Millisecond) // testwait:ok the waiter opens the old file and polls
	if err := os.Remove(p); err != nil {
		t.Fatal(err)
	}
	second, err := TryLockPath(p) // a new file of the same name
	if err != nil {
		t.Fatalf("a new lock file was not lockable: %v", err)
	}
	first()
	time.Sleep(300 * time.Millisecond) // testwait:ok the waiter has every chance to win the old file
	if len(got) > 0 {
		t.Fatal("two holders of one lock name")
	}
	second()
	unlock, _ := testwait.Recv(t, got, "the waiter to take the lock once the real holder let go")
	if unlock == nil {
		t.Fatal("no unlock")
	}
	unlock()
}

// TryLockFile has the same check: a lock won on a file that is no longer
// the path's is dropped and taken again on the file there.
func TestTryLockFileRetriesOnAReplacedFile(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("a lock file that is open cannot be replaced")
	}
	p := filepath.Join(t.TempDir(), "l")
	f, err := openLockFile(p)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := os.Remove(p); err != nil {
		t.Fatal(err)
	}
	if stillNamed(f, p) {
		t.Fatal("a removed path still names the file")
	}
	if err := os.WriteFile(p, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if stillNamed(f, p) {
		t.Fatal("a replacement file is taken for the held one")
	}
}
