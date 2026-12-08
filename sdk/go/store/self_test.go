package store

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
)

func TestDeriveKeyChecksWhatWarrenSends(t *testing.T) {
	good := "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA" // 32 zero bytes
	for name, c := range map[string]struct {
		key string
		ok  bool
	}{
		"32 bytes":   {good, true},
		"31 bytes":   {good[:len(good)-2], false},
		"33 bytes":   {good + "AA", false},
		"bad base64": {"!!!!", false},
		"empty":      {"", false},
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "s.sock")
			ln, err := net.Listen("unix", path)
			if err != nil {
				t.Fatal(err)
			}
			srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(`{"purpose":"p","key":"` + c.key + `"}`))
			}))
			srv.Listener = ln
			srv.Start()
			defer srv.Close()
			cl := NewSocket(path)
			defer cl.Close()
			key, err := cl.DeriveKey(context.Background(), "p")
			if c.ok != (err == nil) || (c.ok && len(key) != 32) {
				t.Fatalf("got %d bytes, %v", len(key), err)
			}
		})
	}
}
