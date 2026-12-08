package joined_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/joined"
)

const mod = "github.com/warren-mesh/warren-mesh/"

// below returns the function names on the calling goroutine below the
// frame of the function that called below: what stays on the goroutine once
// that function has returned, and so what a leak check can still see after a
// Wait that its Done released.
func below() []string {
	pcs := make([]uintptr, 64)
	n := runtime.Callers(3, pcs) // skip Callers, below, and the function that called below
	frames := runtime.CallersFrames(pcs[:n])
	var out []string
	for {
		f, more := frames.Next()
		out = append(out, f.Function)
		if !more {
			return out
		}
	}
}

// foreign is the frames of this module that are not joined's. They are what
// a package that scans for its own frames would take for work.
func foreign(fns []string) []string {
	var bad []string
	for _, fn := range fns {
		if strings.HasPrefix(fn, mod) && !strings.HasPrefix(fn, mod+"sdk/go/lib/joined.") {
			bad = append(bad, fn)
		}
	}
	return bad
}

// These tests are structural, not statistical: the frames below f while f
// runs are the frames that remain after f returns, so they are checked once,
// from the external test package, where inlining is as in a real caller.

func TestGoLeavesOnlyJoinedFramesBelowF(t *testing.T) {
	var wg sync.WaitGroup
	var got []string
	wg.Add(1)
	joined.Go(&wg, func() { got = below() })
	wg.Wait()
	if bad := foreign(got); len(bad) > 0 {
		t.Fatalf("frames outside joined below f: %v (all: %v)", bad, got)
	}
}

func TestAfterFuncLeavesOnlyJoinedFramesBelowF(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var got []string
	finish := joined.AfterFunc(ctx, func() { got = below() })
	cancel()
	finish()
	if len(got) == 0 {
		t.Fatal("f did not run")
	}
	if bad := foreign(got); len(bad) > 0 {
		t.Fatalf("frames outside joined below f: %v (all: %v)", bad, got)
	}
}

func TestHandlerLeavesOnlyJoinedFramesBelowH(t *testing.T) {
	var wg sync.WaitGroup
	var got []string
	enter := func() bool { wg.Add(1); return true }
	h := joined.Handler(&wg, enter, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		got = below()
	}), http.NotFoundHandler())
	srv := httptest.NewServer(h)
	defer srv.Close()
	resp, err := http.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	wg.Wait()
	// Above the joined frame is net/http's: only module frames are checked.
	if len(got) == 0 {
		t.Fatal("h did not run")
	}
	if bad := foreign(got); len(bad) > 0 {
		t.Fatalf("frames outside joined below h: %v (all: %v)", bad, got)
	}
}

// The check itself must be able to fail: the old pattern, a deferred Done in
// the caller's own closure, leaves a frame of this module outside joined, and
// so does a handler written as a closure in the caller.
func TestTheCheckCatchesTheOldPatterns(t *testing.T) {
	var wg sync.WaitGroup
	var got []string
	wg.Add(1)
	go func() {
		defer wg.Done()
		func() { got = below() }()
	}()
	wg.Wait()
	if len(foreign(got)) == 0 {
		t.Fatalf("a deferred Done in the caller's closure was not caught: %v", got)
	}

	wrap := func(wg *sync.WaitGroup, h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			wg.Add(1)
			defer wg.Done()
			h.ServeHTTP(w, r)
		})
	}
	got = nil
	h := wrap(&wg, http.HandlerFunc(func(http.ResponseWriter, *http.Request) { got = below() }))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/", nil))
	wg.Wait()
	if len(foreign(got)) == 0 {
		t.Fatalf("a handler closure in the caller was not caught: %v", got)
	}
}

func TestHandlerCountsAcceptedAndRefusesTheRest(t *testing.T) {
	var wg sync.WaitGroup
	open := true
	h := joined.Handler(&wg, func() bool {
		if open {
			wg.Add(1)
		}
		return open
	}, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }),
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) }))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/", nil))
	if rec.Code != http.StatusNoContent {
		t.Fatalf("accepted request: %d", rec.Code)
	}
	wg.Wait() // the request's Done ran
	open = false
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("refused request: %d", rec.Code)
	}
	wg.Wait() // a refusal is not counted
}

func TestAfterFuncFinishStopsOrWaits(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	ran := false
	joined.AfterFunc(ctx, func() { ran = true })() // finish before ctx ends: f never starts
	cancel()
	if ran {
		t.Fatal("f ran after finish stopped it")
	}
	ctx2, cancel2 := context.WithCancel(context.Background())
	release := make(chan struct{})
	ended := false
	finish := joined.AfterFunc(ctx2, func() { <-release; ended = true })
	cancel2()
	close(release)
	finish() // f has started: finish waits for it
	if !ended {
		t.Fatal("finish returned before f did")
	}
}

func TestAfterFuncFinishTwiceAndNestedStall(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	finish := joined.AfterFunc(ctx, func() {})
	finish() // stops f before it starts
	finish() // a second call must return, not wait for a closer that never ran
	cancel()
	restoreOuter := joined.SetAfterDone(time.Millisecond)
	restoreInner := joined.SetAfterDone(2 * time.Millisecond)
	restoreInner()
	restoreOuter()
}
