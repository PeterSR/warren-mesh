package main

import (
	"context"
	"net"
	"net/http"
	"path/filepath"
	"testing"
)

func serveSections(t *testing.T, body string) string {
	t.Helper()
	sock := filepath.Join(t.TempDir(), "l.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	})}
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })
	return sock
}

// warrenPort is mesh-wide, so only shared.warrenPort counts; one under config
// is ignored.
func TestWarrenPortComesOnlyFromShared(t *testing.T) {
	cfg, err := loadConfig(context.Background(), serveSections(t, `{"config":{"warrenPort":1},"shared":{}}`))
	if err != nil || cfg.WarrenPort != 0 {
		t.Fatalf("config.warrenPort leaked: %d, %v", cfg.WarrenPort, err)
	}
	cfg, err = loadConfig(context.Background(), serveSections(t, `{"config":{"warrenPort":1},"shared":{"warrenPort":7789}}`))
	if err != nil || cfg.WarrenPort != 7789 {
		t.Fatalf("shared.warrenPort: %d, %v", cfg.WarrenPort, err)
	}
}
