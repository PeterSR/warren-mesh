package joined

import (
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
)

// callerFrames is the goroutines now, but the caller's, with a frame that
// names marker: what a Wait that returned must not leave behind of the code
// that called Go.
func callerFrames(marker string) []string {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, 2*len(buf))
	}
	var out []string
	for i, block := range strings.Split(string(buf), "\n\n") {
		if i == 0 {
			continue
		}
		frames, _, _ := strings.Cut(block, "created by")
		if strings.Contains(frames, marker) {
			out = append(out, block)
		}
	}
	return out
}

// The goroutine's last act is the Done inside Go, so what Wait releases has
// no frame of f's package once f has returned, however soon it looks.
func TestGoLeavesNoCallerFrameAfterWait(t *testing.T) {
	for i := 0; i < 2000; i++ {
		var wg sync.WaitGroup
		for j := 0; j < 8; j++ {
			wg.Add(1)
			Go(&wg, func() {})
		}
		wg.Wait()
		if left := callerFrames("joined.TestGoLeavesNoCallerFrameAfterWait"); len(left) > 0 {
			t.Fatalf("round %d: caller frames outlived Wait:\n%s", i, strings.Join(left, "\n\n"))
		}
	}
}

func TestHandlerCountsAcceptedAndRefusesTheRest(t *testing.T) {
	var wg sync.WaitGroup
	open := true
	h := Handler(&wg, func() bool {
		if open {
			wg.Add(1)
		}
		return open
	}, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }))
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
