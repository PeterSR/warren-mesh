// Package joined starts goroutines and serves requests that a WaitGroup
// counts, so that a Wait which returns leaves no frame of the caller's
// package on any of them.
//
// A goroutine that ends with a deferred wg.Done is still on its stack for a
// moment after the Wait it released has returned: it is unwinding past the
// Done. When that deferred Done sits in the caller's own closure, the frame
// is the caller's, and nothing outside the goroutine can tell that frame
// from one that is still working. Here the whole goroutine body, and with it
// the Done, is this package's: once f has returned, the only frames left are
// this package's, which the caller's leak checks do not scan. A frame of the
// caller on a goroutine after Wait is therefore always work, never unwinding.
package joined

import (
	"net/http"
	"sync"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
)

// Go runs f in a goroutine and calls wg.Done when f returns. The caller has
// already called wg.Add(1).
func Go(wg *sync.WaitGroup, f func()) {
	go func() {
		defer wg.Done()
		f()
	}()
}

// Handler serves h for each request enter lets in, and counts the request
// until h returns: enter calls wg.Add(1) and reports true, or refuses. A
// refused request is answered 503 here, on the server's goroutine, which the
// WaitGroup does not wait for and which touches nothing of the caller's.
func Handler(wg *sync.WaitGroup, enter func() bool, h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !enter() {
			upgrade.WriteError(w, http.StatusServiceUnavailable, "not-available", "shutting down")
			return
		}
		defer wg.Done()
		h.ServeHTTP(w, r)
	})
}
