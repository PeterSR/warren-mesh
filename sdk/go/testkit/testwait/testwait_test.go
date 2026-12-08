package testwait

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// fakeT records a Fatalf instead of ending the goroutine, so the failure
// path can be observed. Fatalf panics with a sentinel the caller recovers.
type fakeT struct {
	testing.TB
	msg string
}

type fatal struct{}

func (f *fakeT) Helper() {}
func (f *fakeT) Fatalf(format string, args ...any) {
	f.msg = fmt.Sprintf(format, args...)
	panic(fatal{})
}

// run calls fn and reports the failure message it raised, if any.
func run(fn func(t testing.TB)) (msg string) {
	f := &fakeT{}
	defer func() {
		if r := recover(); r != nil {
			if _, ok := r.(fatal); !ok {
				panic(r)
			}
			msg = f.msg
		}
	}()
	fn(f)
	return ""
}

func TestForReturnsWhenConditionHolds(t *testing.T) {
	var n atomic.Int32
	For(t, "third poll", func() bool { return n.Add(1) >= 3 })
	if n.Load() != 3 {
		t.Fatalf("polled %d times, want 3", n.Load())
	}
}

func TestForFailsWithTheCondition(t *testing.T) {
	t.Setenv(scaleEnv, "1")
	msg := run(func(tb testing.TB) {
		ForUpTo(tb, 50*time.Millisecond, "the moon", func() bool { return false })
	})
	if !strings.Contains(msg, "timed out after 50ms waiting for the moon") {
		t.Fatalf("message = %q", msg)
	}
}

func TestForUpToScales(t *testing.T) {
	t.Setenv(scaleEnv, "3")
	start := time.Now()
	msg := run(func(tb testing.TB) {
		ForUpTo(tb, 30*time.Millisecond, "never", func() bool { return false })
	})
	if !strings.Contains(msg, "timed out after 90ms") {
		t.Fatalf("message = %q", msg)
	}
	if time.Since(start) < 90*time.Millisecond {
		t.Fatalf("gave up after %s, before the scaled bound", time.Since(start))
	}
}

func TestScaleAndTimeout(t *testing.T) {
	cases := []struct {
		env  string
		want float64
	}{
		{"", 1}, {"2", 2}, {"0.5", 0.5}, {"x", 1}, {"0", 1}, {"-3", 1}, {"NaN", 1}, {"Inf", 1},
	}
	for _, c := range cases {
		t.Setenv(scaleEnv, c.env)
		if got, want := Scale(time.Second), time.Duration(c.want*float64(time.Second)); got != want {
			t.Errorf("scale %q: Scale(1s) = %s, want %s", c.env, got, want)
		}
		if got, want := Timeout(), Scale(DefaultTimeout); got != want {
			t.Errorf("scale %q: Timeout() = %s, want %s", c.env, got, want)
		}
	}
}

func TestRecv(t *testing.T) {
	ch := make(chan int, 1)
	ch <- 7
	if v, ok := Recv(t, ch, "a value"); v != 7 || !ok {
		t.Fatalf("Recv = %d, %v", v, ok)
	}
	close(ch)
	if _, ok := Recv(t, ch, "a close"); ok {
		t.Fatal("Recv on a closed channel reported open")
	}
	Closed(t, ch, "a close")
}

func TestRecvTimesOut(t *testing.T) {
	t.Setenv(scaleEnv, "0.001") // 60ms
	msg := run(func(tb testing.TB) {
		Recv(tb, make(chan int), "silence")
	})
	if !strings.Contains(msg, "waiting for silence") {
		t.Fatalf("message = %q", msg)
	}
}

func TestUntil(t *testing.T) {
	n := 0
	if err := Until(context.Background(), func() bool { n++; return n > 2 }); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := Until(ctx, func() bool { return false }); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled", err)
	}
	t.Setenv(scaleEnv, "0.0001")
	if err := Until(context.Background(), func() bool { return false }); !errors.Is(err, ErrTimeout) {
		t.Fatalf("got %v, want ErrTimeout", err)
	}
}
