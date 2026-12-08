// Package testwait is the one way tests in this module wait for something.
//
// A test waits for the exact condition its next step needs, never for a
// proxy for it and never for a fixed time. The timeout is a safety net that
// turns a hang into a failure with a message; it is generous and is not a
// tuning knob. A test that fails because the timeout was too short has the
// wrong condition, or has found a bug in the product.
//
// WARREN_TEST_TIMEOUT_SCALE (a float, default 1) multiplies every timeout
// here, for slow machines and for runs under heavy instrumentation.
//
// The package imports only the standard library, so any test in the module
// may use it, the SDK's and the plugins' included.
//
// This package is shared by Warren and the SDK and is outside the SDK's compatibility promise; it may change in any release.
package testwait

import (
	"context"
	"errors"
	"os"
	"strconv"
	"testing"
	"time"
)

// DefaultTimeout is the unscaled safety-net timeout of For and Recv.
const DefaultTimeout = 60 * time.Second

const (
	firstPoll = 10 * time.Millisecond
	maxPoll   = 100 * time.Millisecond
)

// scaleEnv names the environment variable that scales every timeout.
const scaleEnv = "WARREN_TEST_TIMEOUT_SCALE"

// scaleFactor reads the scale from the environment: a positive, finite float,
// otherwise 1.
func scaleFactor() float64 {
	s := os.Getenv(scaleEnv)
	if s == "" {
		return 1
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || !(f > 0) || f > 1e6 {
		return 1
	}
	return f
}

// Scale returns d multiplied by WARREN_TEST_TIMEOUT_SCALE.
func Scale(d time.Duration) time.Duration {
	return time.Duration(float64(d) * scaleFactor())
}

// Timeout returns the scaled default timeout, for code that needs a context
// deadline or a client timeout of its own.
func Timeout() time.Duration { return Scale(DefaultTimeout) }

// For polls cond until it returns true and fails the test if it does not
// within the scaled default timeout. what names the condition in the failure
// message, as "waiting for <what>".
func For(t testing.TB, what string, cond func() bool) {
	t.Helper()
	wait(t, Timeout(), what, cond)
}

// ForUpTo is For with a bound of its own, for the rare test that asserts
// something must happen within d. d is scaled like every other timeout, and
// must still be generous: it is a bound a loaded CI machine meets, not a
// measurement. Prefer For.
func ForUpTo(t testing.TB, d time.Duration, what string, cond func() bool) {
	t.Helper()
	wait(t, Scale(d), what, cond)
}

// Recv receives from ch, failing the test if nothing arrives within the
// scaled default timeout. It returns the value and whether ch was open, as
// a receive with two results does.
func Recv[T any](t testing.TB, ch <-chan T, what string) (T, bool) {
	t.Helper()
	timer := time.NewTimer(Timeout())
	defer timer.Stop()
	select {
	case v, ok := <-ch:
		return v, ok
	case <-timer.C:
		var zero T
		t.Fatalf("timed out after %s waiting for %s", Timeout(), what)
		return zero, false
	}
}

// Closed waits for ch to be closed or to deliver a value, failing the test
// on timeout.
func Closed[T any](t testing.TB, ch <-chan T, what string) {
	t.Helper()
	Recv(t, ch, what)
}

// ErrTimeout is what Until returns when the scaled default timeout passes
// before the condition holds.
var ErrTimeout = errors.New("testwait: timed out")

// Until is For for code that has no testing.TB, such as a test double's
// method, and must return an error instead of failing the test. It polls
// cond until it holds (nil), ctx ends (ctx.Err()) or the scaled default
// timeout passes (ErrTimeout), so the caller can tell which bound fired.
func Until(ctx context.Context, cond func() bool) error {
	timer := time.NewTimer(Timeout())
	defer timer.Stop()
	pause := firstPoll
	for {
		if cond() {
			return nil
		}
		wake := time.NewTimer(pause)
		select {
		case <-ctx.Done():
			wake.Stop()
			return ctx.Err()
		case <-timer.C:
			wake.Stop()
			return ErrTimeout
		case <-wake.C:
		}
		if pause < maxPoll {
			pause = min(pause*2, maxPoll)
		}
	}
}

func wait(t testing.TB, limit time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(limit)
	pause := firstPoll
	for {
		if cond() {
			return
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("timed out after %s waiting for %s", limit, what)
			return
		}
		time.Sleep(pause)
		if pause < maxPoll {
			pause = min(pause*2, maxPoll)
		}
	}
}
