package artifact

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func hexOf(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

func TestPutVerifiesAndPublishes(t *testing.T) {
	s := &Store{Dir: t.TempDir()}
	data := []byte("binary")
	h := hexOf(data)
	if _, err := s.Put(h, "bench", bytes.NewReader([]byte("other")), 0); !errors.Is(err, ErrMismatch) {
		t.Fatalf("wrong bytes: %v", err)
	}
	if s.Has(h) {
		t.Fatal("wrong bytes were published")
	}
	p, err := s.Put(h, "bench", bytes.NewReader(data), 0)
	if err != nil {
		t.Fatal(err)
	}
	if p != filepath.Join(s.Dir, "sha256", h, "bench") {
		t.Fatalf("path %s", p)
	}
	if _, err := s.Verify(h); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put(h, "../x", bytes.NewReader(data), 0); err == nil {
		t.Fatal("a name with a separator was accepted")
	}
	if _, err := s.Put(hexOf([]byte("big")), "", bytes.NewReader([]byte("big")), 2); err == nil {
		t.Fatal("an oversized artifact was accepted")
	}
	ents, _ := os.ReadDir(filepath.Join(s.Dir, "sha256"))
	for _, e := range ents {
		if strings.HasPrefix(e.Name(), ".tmp-") {
			t.Fatalf("left %s behind", e.Name())
		}
	}
	// Tampering after publish is caught by Verify.
	os.WriteFile(p, []byte("tampered"), 0o700)
	if _, err := s.Verify(h); !errors.Is(err, ErrMismatch) {
		t.Fatalf("tampered: %v", err)
	}
}

func TestGCKeepsReferencedAndRecent(t *testing.T) {
	s := &Store{Dir: t.TempDir()}
	put := func(b string, age time.Duration) string {
		h := hexOf([]byte(b))
		p, err := s.Put(h, "", strings.NewReader(b), 0)
		if err != nil {
			t.Fatal(err)
		}
		old := time.Now().Add(-age) // testwait:ok a fixed past instant for file ages
		os.Chtimes(p, old, old)
		os.Chtimes(filepath.Dir(p), old, old)
		return h
	}
	ref := put("referenced", 30*24*time.Hour)
	oldUnref := put("old", 8*24*time.Hour)
	fresh := put("fresh", time.Hour)
	if err := s.WriteRefs("default", []string{"sha256:" + ref}); err != nil {
		t.Fatal(err)
	}
	res, err := s.GC(time.Now(), Cap)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Removed) != 1 || res.Removed[0] != oldUnref || !s.Has(ref) || !s.Has(fresh) {
		t.Fatalf("gc: %+v", res)
	}
	// Over the cap, recent unreferenced artifacts go too, but never
	// referenced ones.
	res, err = s.GC(time.Now(), 0)
	if err != nil {
		t.Fatal(err)
	}
	if s.Has(fresh) || !s.Has(ref) {
		t.Fatalf("gc over cap: %+v", res)
	}
}

func TestFetchPolicy(t *testing.T) {
	data := []byte("artifact bytes")
	h := hexOf(data)
	mux := http.NewServeMux()
	mux.HandleFunc("/a", func(w http.ResponseWriter, r *http.Request) { w.Write(data) })
	mux.HandleFunc("/wrong", func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("evil")) })
	mux.HandleFunc("/loop", func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, "/loop", http.StatusFound) })
	mux.HandleFunc("/big", func(w http.ResponseWriter, r *http.Request) { w.Write(bytes.Repeat([]byte("x"), 100)) })
	srv := httptest.NewTLSServer(mux)
	defer srv.Close()
	plain := httptest.NewServer(mux)
	defer plain.Close()
	mux.HandleFunc("/downgrade", func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, plain.URL+"/a", http.StatusFound) })
	p := Policy{Transport: srv.Client().Transport}
	s := &Store{Dir: t.TempDir()}
	put := func(r io.Reader) error { _, err := s.Put(h, "a", r, 0); return err }
	if err := p.Fetch(context.Background(), srv.URL+"/a", h, put); err != nil {
		t.Fatal(err)
	}
	if !s.Has(h) {
		t.Fatal("not stored")
	}
	s2 := &Store{Dir: t.TempDir()}
	put2 := func(r io.Reader) error { _, err := s2.Put(h, "a", r, 0); return err }
	for name, u := range map[string]string{
		"wrong bytes":       srv.URL + "/wrong",
		"redirect loop":     srv.URL + "/loop",
		"redirect to http":  srv.URL + "/downgrade",
		"plain http":        plain.URL + "/a",
		"user info":         strings.Replace(srv.URL, "https://", "https://u:p@", 1) + "/a",
		"not an url at all": "ftp://x/y",
	} {
		if err := p.Fetch(context.Background(), u, h, put2); err == nil {
			t.Errorf("%s: fetched", name)
		}
	}
	small := p
	small.MaxBytes = 10
	if err := small.Fetch(context.Background(), srv.URL+"/big", hexOf(bytes.Repeat([]byte("x"), 100)), func(r io.Reader) error { _, err := io.Copy(io.Discard, r); return err }); err == nil {
		t.Error("oversized body fetched")
	}
	hosts := p
	hosts.Hosts = []string{"example.org"}
	if err := hosts.Fetch(context.Background(), srv.URL+"/a", h, put2); err == nil {
		t.Error("host outside the allow-list fetched")
	}
	if s2.Has(h) {
		t.Fatal("a refused fetch stored something")
	}
}

func TestPutHitRestartsRetention(t *testing.T) {
	s := &Store{Dir: t.TempDir()}
	body := []byte("payload")
	sum := sha256.Sum256(body)
	h := hex.EncodeToString(sum[:])
	p, err := s.Put(h, "blob", bytes.NewReader(body), 0)
	if err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-30 * 24 * time.Hour) // testwait:ok a fixed past instant for file ages
	for _, f := range []string{p, filepath.Dir(p)} {
		if err := os.Chtimes(f, old, old); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Put(h, "blob", bytes.NewReader(body), 0); err != nil {
		t.Fatal(err)
	}
	r, err := s.GC(time.Now(), Cap)
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Removed) != 0 || !s.Has(h) {
		t.Fatalf("a re-put artifact was collected: %+v", r)
	}
	// An extra reference keeps an old artifact too.
	for _, f := range []string{p, filepath.Dir(p)} {
		_ = os.Chtimes(f, old, old)
	}
	r, err = s.GC(time.Now(), Cap, "sha256:"+h)
	if err != nil || len(r.Removed) != 0 {
		t.Fatalf("extra reference ignored: %+v %v", r, err)
	}
}

func TestPutFileRefusesScript(t *testing.T) {
	s := &Store{Dir: t.TempDir()}
	dir := t.TempDir()
	script := filepath.Join(dir, "app.sh")
	if err := os.WriteFile(script, []byte("#!/bin/sh\necho hi\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	_, _, err := s.PutFile(script)
	if err == nil || !strings.Contains(err.Error(), script+" is a script (#!); Warren runs only executables it can check by hash.") {
		t.Fatalf("script: %v", err)
	}
	if ents, _ := os.ReadDir(filepath.Join(s.Dir, "sha256")); len(ents) != 0 {
		t.Fatalf("a refused script left %d entries", len(ents))
	}
	bin := filepath.Join(dir, "tool")
	if err := os.WriteFile(bin, []byte("\x7fELF binary"), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.PutFile(bin); err != nil {
		t.Fatalf("binary: %v", err)
	}
}

// Bytes damaged after they were stored are never repaired by a Put, which
// keeps what a name holds: Discard drops them, and only them.
func TestDiscardDropsOnlyDamaged(t *testing.T) {
	s := &Store{Dir: t.TempDir(), Mesh: "m"}
	data := []byte("binary")
	h := hexOf(data)
	p, err := s.Put(h, "bench", bytes.NewReader(data), 0)
	if err != nil {
		t.Fatal(err)
	}
	if gone, err := s.Discard(h); err != nil || gone || !s.Has(h) {
		t.Fatalf("intact artifact: gone %v, err %v, has %v", gone, err, s.Has(h))
	}
	if err := os.WriteFile(p, []byte("binarx"), 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Verify(h); !errors.Is(err, ErrMismatch) {
		t.Fatalf("damaged bytes verify: %v", err)
	}
	if gone, err := s.Discard(h); err != nil || !gone || s.Has(h) {
		t.Fatalf("damaged artifact: gone %v, err %v, has %v", gone, err, s.Has(h))
	}
	if _, err := s.Put(h, "bench", bytes.NewReader(data), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Verify(h); err != nil {
		t.Fatalf("stored again: %v", err)
	}
	if gone, err := s.Discard(strings.Repeat("ab", 32)); err != nil || gone {
		t.Fatalf("missing artifact: %v %v", gone, err)
	}
}

// A use renews an artifact's use time only once it is stale: a binary used
// on every reconcile keeps its change time, so the hash caches of the
// supervisors that inspect its processes stay valid.
func TestUseRenewsOnlyAStaleUseTime(t *testing.T) {
	s := &Store{Dir: t.TempDir(), Mesh: "m", State: t.TempDir()}
	src := filepath.Join(t.TempDir(), "tool")
	if err := os.WriteFile(src, []byte("bytes"), 0o700); err != nil {
		t.Fatal(err)
	}
	h, p, err := s.PutFile(src)
	if err != nil {
		t.Fatal(err)
	}
	recent := time.Now().Add(-time.Minute).Truncate(time.Second) // testwait:ok a fixed past instant for file ages
	if err := os.Chtimes(p, recent, recent); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Use(h); err != nil {
		t.Fatal(err)
	}
	if fi, _ := os.Stat(p); !fi.ModTime().Equal(recent) {
		t.Fatalf("a recent use time was renewed: %v", fi.ModTime())
	}
	old := time.Now().Add(-2 * touchEvery) // testwait:ok a fixed past instant for file ages
	if err := os.Chtimes(p, old, old); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Use(h); err != nil {
		t.Fatal(err)
	}
	if fi, _ := os.Stat(p); time.Since(fi.ModTime()) > time.Minute {
		t.Fatalf("a stale use time was not renewed: %v", fi.ModTime())
	}
}
