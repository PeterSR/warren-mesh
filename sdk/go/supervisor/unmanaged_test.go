package supervisor

import (
	"context"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// The client carries the seed token and trusts the answers: a socket that
// another user serves (one swapped into a shared runtime directory) is
// refused.
func TestClientRefusesSocketOfAnotherUser(t *testing.T) {
	dir, err := os.MkdirTemp("", "supuid")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	sock := filepath.Join(dir, "supervisor.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"Mesh":"m"}`))
	})}
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), testwait.Timeout())
	defer cancel()
	c := NewClient(sock)
	defer c.Close()
	if err := c.Do(ctx, http.MethodGet, "desired", nil, nil); err != nil {
		t.Fatalf("a socket of this user: %v", err)
	}
	c.Close()
	old := peerUID
	t.Cleanup(func() { peerUID = old })
	peerUID = func(net.Conn) (int, bool) { return os.Geteuid() + 1, true }
	err = c.Do(ctx, http.MethodGet, "desired", nil, nil)
	if err == nil || !strings.Contains(err.Error(), "served by uid") {
		t.Fatalf("a socket of another user: %v", err)
	}
}

// An unmanaged supervisor has no token to check Warren by: it refuses a
// runtime directory whose base is not private, as Warren does.
func TestUnmanagedRefusesSharedRuntimeBase(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("mode is not checked on Windows")
	}
	root := t.TempDir()
	base := filepath.Join(root, "base")
	if err := os.MkdirAll(filepath.Join(base, "m"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(base, 0o755); err != nil {
		t.Fatal(err)
	}
	state := filepath.Join(root, "state")
	if err := os.Mkdir(state, 0o700); err != nil {
		t.Fatal(err)
	}
	cmd := Commands{Name: "test", Version: "t", BackendName: "fake", Backend: func(Seed) Backend { return &fakeBackend{} }}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err := cmd.RunCommand(ctx, []string{"run", "--mesh", "m", "--unmanaged", "--state-dir", state, "--runtime-dir", filepath.Join(base, "m")})
	if err == nil || !strings.Contains(err.Error(), "runtime directory") {
		t.Fatalf("unmanaged run under a runtime base open to others: %v", err)
	}
}
