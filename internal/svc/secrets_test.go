package svc

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

type fakeSecrets struct {
	mu  sync.Mutex
	ch  chan struct{}
	ver string
}

func (f *fakeSecrets) Secret(program, name string) (*SecretValue, error) {
	switch {
	case program != "p":
		return nil, ErrNoSecret
	case name == "db":
		return &SecretValue{Name: "db", From: "k", Epoch: "e", Data: map[string][]byte{"password": []byte("hunter2")}}, nil
	case name == "later":
		return nil, ErrSecretUnavailable
	}
	return nil, ErrNoSecret
}

func (f *fakeSecrets) SecretRefs(program string) ([]SecretRef, string, <-chan struct{}) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return []SecretRef{{Name: "db", From: "k", As: "api", State: "delivered", Epoch: "e"}}, f.ver, f.ch
}

func TestSecretEndpoints(t *testing.T) {
	f := &fakeSecrets{ch: make(chan struct{}), ver: "1"}
	r := &Registry{cfg: Config{Secrets: f}, ctx: context.Background()}
	mux := r.serviceMux(&local{spec: Spec{Program: "p"}})
	get := func(path string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest("GET", path, nil))
		return rec
	}
	rec := get("/v1/secrets/db")
	var v struct {
		Data map[string][]byte
	}
	if rec.Code != 200 || rec.Header().Get("Cache-Control") != "no-store" || json.Unmarshal(rec.Body.Bytes(), &v) != nil || string(v.Data["password"]) != "hunter2" {
		t.Fatalf("db: %d %s", rec.Code, rec.Body)
	}
	if rec := get("/v1/secrets/later"); rec.Code != 503 || rec.Header().Get("X-Warren-Error") != "unavailable" {
		t.Fatalf("later: %d %s", rec.Code, rec.Body)
	}
	if rec := get("/v1/secrets/nope"); rec.Code != 404 || rec.Header().Get("X-Warren-Error") != "no-target" {
		t.Fatalf("nope: %d %s", rec.Code, rec.Body)
	}
	// A child's service socket serves no secrets.
	child := r.serviceMux(&local{spec: Spec{Program: "p"}, child: &child{}})
	crec := httptest.NewRecorder()
	child.ServeHTTP(crec, httptest.NewRequest("GET", "/v1/secrets/db", nil))
	if crec.Code != 404 {
		t.Fatalf("child: %d %s", crec.Code, crec.Body)
	}
	// The list holds with watch until the version changes.
	done := make(chan *httptest.ResponseRecorder)
	go func() { done <- get("/v1/secrets?watch=1&since=1") }()
	select {
	case <-done:
		t.Fatal("the watch answered without a change")
	case <-time.After(100 * time.Millisecond): // testwait:ok negative check: the watch must stay held
	}
	f.mu.Lock()
	f.ver = "2"
	close(f.ch)
	f.mu.Unlock()
	rec, _ = testwait.Recv(t, done, "the watch to answer after a change")
	if rec.Code != 200 || !json.Valid(rec.Body.Bytes()) {
		t.Fatalf("watch: %d %s", rec.Code, rec.Body)
	}
}
