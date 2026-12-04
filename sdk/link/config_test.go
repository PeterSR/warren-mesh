package link

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/testwait"
)

func TestReadConfigIfServed(t *testing.T) {
	var cfg struct{ Port int }
	dir, err := os.MkdirTemp("/tmp", "lc-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	sock := filepath.Join(dir, "link.sock")
	// No socket: the plugin runs standalone and nothing is read.
	if served, err := ReadConfigIfServed(context.Background(), sock, &cfg); served || err != nil {
		t.Fatalf("no socket: %v %v", served, err)
	}
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"config":{"port":7791,"other":true}}`))
	})}
	go srv.Serve(ln)
	defer srv.Close()
	if served, err := ReadConfigIfServed(context.Background(), sock, &cfg); !served || err != nil || cfg.Port != 7791 {
		t.Fatalf("served: %v %v %+v", served, err, cfg)
	}
}

func TestListenRetryWaitsForRelease(t *testing.T) {
	old := listenWait
	defer func() { listenWait = old }()
	busy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := busy.Addr().String()
	listenWait = 300 * time.Millisecond
	_, err = ListenRetry(context.Background(), addr)
	if err == nil || !strings.Contains(err.Error(), "cannot listen on "+addr) || !errors.Is(err, errors.Unwrap(err)) ||
		!strings.Contains(err.Error(), "in use") {
		t.Fatalf("clash: %v", err)
	}
	// An instance being replaced releases its port a moment later.
	listenWait = testwait.Timeout()
	go func() { time.Sleep(400 * time.Millisecond); busy.Close() }() // testwait:ok the port is released while ListenRetry is retrying; that delay is the case under test
	ln, err := ListenRetry(context.Background(), addr)
	if err != nil {
		t.Fatalf("after release: %v", err)
	}
	ln.Close()
}

func serveConfig(t *testing.T, body string) string {
	dir, err := os.MkdirTemp("/tmp", "lc-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	sock := filepath.Join(dir, "link.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(body)) })}
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })
	return sock
}

// The plugin reads both sections; one a server leaves out (an older Warren)
// comes back empty, and ReadConfig still reads just the config.
func TestReadSections(t *testing.T) {
	var cfg, shared struct{ Port, Other int }
	sock := serveConfig(t, `{"config":{"other":1},"shared":{"port":7791}}`)
	if served, err := ReadSectionsIfServed(context.Background(), sock, &cfg, &shared); !served || err != nil || cfg.Other != 1 || cfg.Port != 0 || shared.Port != 7791 {
		t.Fatalf("both: %v %v %+v %+v", served, err, cfg, shared)
	}
	cfg, shared = struct{ Port, Other int }{}, struct{ Port, Other int }{}
	sock = serveConfig(t, `{"config":{"other":1}}`)
	if err := ReadSections(context.Background(), sock, &cfg, &shared); err != nil || cfg.Other != 1 || shared.Port != 0 {
		t.Fatalf("missing shared: %v %+v %+v", err, cfg, shared)
	}
	cfg = struct{ Port, Other int }{}
	if err := ReadConfig(context.Background(), sock, &cfg); err != nil || cfg.Other != 1 {
		t.Fatalf("ReadConfig: %v %+v", err, cfg)
	}
	if served, err := ReadSectionsIfServed(context.Background(), filepath.Join(t.TempDir(), "none"), &cfg, &shared); served || err != nil {
		t.Fatalf("no socket: %v %v", served, err)
	}
}
