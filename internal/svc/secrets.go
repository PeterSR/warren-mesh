package svc

import (
	"errors"
	"net/http"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
)

// Secrets on service.sock: a Service program reads its
// `as: api` secrets with GET /v1/secrets/<name> and watches the epochs of
// all its secrets with GET /v1/secrets (the `notify` change indication). The
// daemon decides what is delivered; this file only serves it.

// SecretSource is what the service layer asks about a program's secrets.
type SecretSource interface {
	// Secret returns the values of the program's `as: api` entry name, or
	// ErrNoSecret or ErrSecretUnavailable.
	Secret(program, name string) (*SecretValue, error)
	// SecretRefs lists the program's entries, a version of that list, and a
	// channel closed on its next change.
	SecretRefs(program string) (refs []SecretRef, version string, changed <-chan struct{})
}

// SecretValue is one delivered Secret. Data holds plaintext: the caller
// zeroes it after use.
type SecretValue struct {
	Name, From, Epoch string
	Data              map[string][]byte
}

// SecretRef is one entry of a Program's `secrets` without its values: the
// change indication.
type SecretRef struct {
	Name  string `json:"name"`
	From  string `json:"from"`
	As    string `json:"as"`
	State string `json:"state"`
	Epoch string `json:"epoch,omitempty"`
}

var (
	// ErrNoSecret: the program has no `as: api` entry of that name.
	ErrNoSecret = errors.New("no such secret")
	// ErrSecretUnavailable: the entry exists but nothing is delivered.
	ErrSecretUnavailable = errors.New("secret unavailable")
)

func (r *Registry) secretProgram(l *local) string {
	if l.child != nil {
		return ""
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return l.spec.Program
}

// serveSecret answers GET /v1/secrets/{name}.
func (r *Registry) serveSecret(l *local, w http.ResponseWriter, req *http.Request) {
	program := r.secretProgram(l)
	if r.cfg.Secrets == nil || program == "" {
		upgrade.WriteError(w, 404, "no-target", "no such secret")
		return
	}
	v, err := r.cfg.Secrets.Secret(program, req.PathValue("name"))
	switch {
	case errors.Is(err, ErrSecretUnavailable):
		upgrade.WriteError(w, 503, "unavailable", "the secret is not delivered to this node")
		return
	case err != nil:
		upgrade.WriteError(w, 404, "no-target", "no such secret for this program (as: api)")
		return
	}
	defer func() {
		for _, b := range v.Data {
			clear(b)
		}
	}()
	w.Header().Set("Cache-Control", "no-store")
	upgrade.WriteJSON(w, 200, map[string]any{"name": v.Name, "from": v.From, "epoch": v.Epoch, "data": v.Data})
}

// serveSecretRefs answers GET /v1/secrets, holding with watch until the
// version differs from since.
func (r *Registry) serveSecretRefs(l *local, w http.ResponseWriter, req *http.Request) {
	program := r.secretProgram(l)
	answer := func(refs []SecretRef, ver string) {
		if refs == nil {
			refs = []SecretRef{}
		}
		w.Header().Set("Cache-Control", "no-store")
		upgrade.WriteJSON(w, 200, map[string]any{"version": ver, "secrets": refs})
	}
	if r.cfg.Secrets == nil || program == "" {
		answer(nil, "0")
		return
	}
	q := req.URL.Query()
	watch := q.Get("watch") == "1" || q.Get("watch") == "true"
	since := q.Get("since")
	timeout := time.NewTimer(maxWatch)
	defer timeout.Stop()
	for {
		refs, ver, ch := r.cfg.Secrets.SecretRefs(program)
		if !watch || since == "" || ver != since {
			answer(refs, ver)
			return
		}
		select {
		case <-ch:
		case <-timeout.C:
			answer(refs, ver)
			return
		case <-req.Context().Done():
			return
		case <-r.ctx.Done():
			return
		}
	}
}
