package wgrun

import (
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"net/http"
	"sync"
	"syscall"
	"time"

	"github.com/warren-mesh/warren-mesh/plugins/warren-link-wireguard-netstack/internal/wglink"
	"github.com/warren-mesh/warren-mesh/sdk/go/store"
)

// Purpose is the key purpose this plugin derives its WireGuard key for.
const Purpose = "wireguard"

type eventKind int

const (
	evView    eventKind = iota // a new view of the adverts
	evFrozen                   // store access was refused
	evResumed                  // access is back, same mesh and key
	evRekeyed                  // access is back, mesh or key differs: restart
)

type storeEvent struct {
	kind    eventKind
	entries []store.Entry // evView
	state   string        // evResumed: "active" or "leaving"
}

// refused reports a 403 refused answer: the node left or is not active, the
// role was revoked, or a rolled-back Warren does not know the grant.
func refused(err error) bool {
	var e *store.Error
	return errors.As(err, &e) && e.Status == http.StatusForbidden
}

// notYet reports the errors that mean the socket or the membership is not
// there yet: no socket, nothing listening, or a refusal.
func notYet(err error) (what string, ok bool) {
	switch {
	case refused(err):
		return "waiting for this node to be an active member", true
	case errors.Is(err, fs.ErrNotExist), errors.Is(err, syscall.ECONNREFUSED):
		return "waiting for this node to join a mesh", true
	}
	return "", false
}

// waiter polls the store for self and the derived key, on a doubling wait.
type waiter struct {
	cl    *store.Client
	clock Clock
	t     Timers
	log   *slog.Logger
	trace func(string)
	warn  Once
	vet   func(store.Self) error // checked before the key is derived; an error ends the wait
}

// programError is a vet failure: the plugin must exit, not wait.
type programError struct{ err error }

func (e programError) Error() string { return e.err.Error() }
func (e programError) Unwrap() error { return e.err }

func newWaiter(cl *store.Client, clock Clock, t Timers, log *slog.Logger, trace func(string)) *waiter {
	return &waiter{cl: cl, clock: clock, t: t, log: log, trace: trace, warn: Once{Every: time.Minute}}
}

// await returns once the store answers self and derives the key. The wait
// between tries doubles from WaitMin to WaitMax. A reason that means "not yet"
// is logged once until it changes; any other error at most once a minute. It
// returns the context's error if ctx ends.
func (w *waiter) await(ctx context.Context) (store.Self, []byte, error) {
	bo := Backoff{Min: w.t.WaitMin, Max: w.t.WaitMax}
	last := ""
	for {
		self, err := w.cl.Self(ctx)
		var key []byte
		if err == nil && w.vet != nil {
			if verr := w.vet(self); verr != nil {
				return self, nil, programError{verr}
			}
		}
		if err == nil {
			key, err = w.cl.DeriveKey(ctx, Purpose)
		}
		if err == nil {
			return self, key, nil
		}
		if ctx.Err() != nil {
			return store.Self{}, nil, ctx.Err()
		}
		if what, ok := notYet(err); ok {
			if what != last {
				w.log.Info(what)
				last = what
			}
		} else if w.warn.Allow(w.clock.Now(), err.Error()) {
			w.log.Warn("store is not answering", "err", err)
		}
		w.trace("waiting")
		if !Sleep(w.clock, bo.Next(), ctx.Done()) {
			return store.Self{}, nil, ctx.Err()
		}
	}
}

// storeLoop watches the advert view and turns what it sees into events. On a
// refusal (or when asked to freeze, because a publish was refused) it reports
// evFrozen and polls for access again; other errors only back off.
type storeLoop struct {
	w      *waiter
	mesh   string
	key    string // this node's WireGuard public key, hex
	events chan<- storeEvent

	mu     sync.Mutex
	cancel context.CancelFunc
	req    bool
}

// requestFreeze ends the watch in flight and makes the loop poll for access.
func (s *storeLoop) requestFreeze() {
	s.mu.Lock()
	s.req = true
	if s.cancel != nil {
		s.cancel()
	}
	s.mu.Unlock()
}

func (s *storeLoop) begin(ctx context.Context) (context.Context, context.CancelFunc) {
	wctx, cancel := context.WithCancel(ctx)
	s.mu.Lock()
	s.cancel = cancel
	if s.req {
		cancel()
	}
	s.mu.Unlock()
	return wctx, cancel
}

func (s *storeLoop) end(cancel context.CancelFunc) (forced bool) {
	s.mu.Lock()
	forced, s.req, s.cancel = s.req, false, nil
	s.mu.Unlock()
	cancel()
	return forced
}

func (s *storeLoop) send(ctx context.Context, ev storeEvent) bool {
	select {
	case s.events <- ev:
		return true
	case <-ctx.Done():
		return false
	}
}

func (s *storeLoop) run(ctx context.Context) {
	defer s.w.trace("store-loop-ended")
	filter := store.Filter{Kind: "Status", Names: []string{wglink.AdvertName}}
	bo := Backoff{Min: s.w.t.WaitMin, Max: s.w.t.WaitMax}
	since := ""
	for ctx.Err() == nil {
		wctx, cancel := s.begin(ctx)
		v, err := s.w.cl.Watch(wctx, filter, since)
		forced := s.end(cancel)
		switch {
		case ctx.Err() != nil:
			return
		case forced || refused(err):
			if !s.freeze(ctx) {
				return
			}
			since = ""
		case err != nil:
			// Warren restarting, the socket gone for a moment: keep
			// everything, try again. Never lost access.
			if s.w.warn.Allow(s.w.clock.Now(), err.Error()) {
				s.w.log.Warn("watching the store failed, retrying", "err", err)
			}
			if !Sleep(s.w.clock, bo.Next(), ctx.Done()) {
				return
			}
		default:
			bo.Reset()
			since = v.Version
			if v.Reset && !s.send(ctx, storeEvent{kind: evView, entries: v.Objects}) {
				return
			}
		}
	}
}

// freeze reports the loss of access, then waits for it to return. It returns
// false if the run ended or the plugin must restart (the event is sent).
func (s *storeLoop) freeze(ctx context.Context) bool {
	if !s.send(ctx, storeEvent{kind: evFrozen}) {
		return false
	}
	self, okm, err := s.w.await(ctx)
	if err != nil {
		return false
	}
	mine, _, nerr := wglink.NewSelf(self.Mesh, self.Node, okm)
	clear(okm)
	if nerr != nil || self.Mesh != s.mesh || mine.Key != s.key {
		s.send(ctx, storeEvent{kind: evRekeyed})
		return false
	}
	return s.send(ctx, storeEvent{kind: evResumed, state: self.State})
}
