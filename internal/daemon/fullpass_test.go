//go:build !windows

package daemon

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// A Program whose binary is a plain path is checked by the reconciler on disk,
// and none of the keys that let a pass be skipped lists that file. Creating
// the binary after the Program was applied changes nothing the keys can see:
// only the forced full pass notices it.
func TestFullPassPicksUpAnUnwatchedChange(t *testing.T) {
	root := tmp(t)
	ctx, cancel := context.WithCancel(context.Background())
	d, err := Start(ctx, Config{StateDir: filepath.Join(root, "s"), RuntimeDir: filepath.Join(root, "r"), Log: quietLog(),
		LoopTick: 20 * time.Millisecond, FullEvery: 5})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() { cancel(); d.Close() })
	bin := filepath.Join(root, "late-binary")
	apply(t, d, prog("late", bin))
	state := func() string {
		for _, p := range d.Programs() {
			if p.Name == "late" {
				return p.State
			}
		}
		return ""
	}
	testwait.For(t, "the Program to fail for its missing binary", func() bool { return state() == "failed" })
	// A real executable: the running test binary.
	src, err := os.Open(os.Args[0])
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	dst, err := os.OpenFile(bin, os.O_CREATE|os.O_WRONLY, 0o700)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(dst, src); err != nil {
		t.Fatal(err)
	}
	if err := dst.Close(); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "the full pass to notice the binary", func() bool { return state() != "failed" })
}

func TestAdvanceFullPassEveryFullEveryTicks(t *testing.T) {
	d := &Daemon{cfg: Config{LoopTick: time.Second, FullEvery: 3}}
	t0 := time.Unix(1000, 0)
	for i, step := range []struct {
		at   time.Duration
		want string
	}{{0, "0"}, {time.Second, "0"}, {2 * time.Second, "0"}, {3 * time.Second, "1"}, {4 * time.Second, "1"}, {6 * time.Second, "2"}} {
		d.advanceFullPass(t0.Add(step.at))
		if got := d.passKey(); got != step.want {
			t.Fatalf("step %d: epoch %s, want %s", i, got, step.want)
		}
	}
}
