package updater

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/client"
	"github.com/warren-mesh/warren-mesh/sdk/go/store"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// fakeStore serves store.sock: artifacts by hash, and records uploads.
func fakeStore(t *testing.T, dir string, have map[string][]byte) {
	t.Helper()
	ln, err := net.Listen("unix", filepath.Join(dir, "store.sock"))
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/store/artifacts/{ref}", func(w http.ResponseWriter, r *http.Request) {
		b, ok := have[strings.TrimPrefix(r.PathValue("ref"), "sha256:")]
		if !ok {
			http.Error(w, `{"error":"no-target","detail":"x"}`, 404)
			return
		}
		w.Write(b)
	})
	srv := &http.Server{Handler: mux}
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })
}

func hexOf(b []byte) string { s := sha256.Sum256(b); return hex.EncodeToString(s[:]) }

func ask(t *testing.T, p *Plugin, path string) *http.Response {
	t.Helper()
	a, b := net.Pipe()
	go p.serveStream(&client.Stream{Conn: b})
	req, _ := http.NewRequest("GET", "http://update"+path, nil)
	_ = a.SetDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok safety-net connection deadline, scaled
	go req.Write(a)
	res, err := http.ReadResponse(bufio.NewReader(a), req)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func TestServesStoreContents(t *testing.T) {
	dir, err := os.MkdirTemp("", "upd")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	data := []byte("artifact")
	fakeStore(t, dir, map[string][]byte{hexOf(data): data})
	p, err := New(Config{ProgramDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	res := ask(t, p, "/v2/artifacts/sha256:"+hexOf(data))
	if res.StatusCode != 200 || res.ContentLength != int64(len(data)) {
		t.Fatalf("have: %d %d", res.StatusCode, res.ContentLength)
	}
	for path, want := range map[string]int{
		"/v2/artifacts/sha256:" + hexOf([]byte("other")): 404,
		"/v2/artifacts/../../etc/passwd":                 400,
		"/v1/store/artifacts/x":                          404,
	} {
		if res := ask(t, p, path); res.StatusCode != want || res.Header.Get("X-Warren-Error") == "" {
			t.Errorf("%s: %d, want %d", path, res.StatusCode, want)
		}
	}
}

// endless is a reader that counts what was read from it and never ends.
type endless struct {
	read  int64
	chunk []byte
	head  []byte
}

func (e *endless) Read(b []byte) (int, error) {
	src := e.chunk
	if len(e.head) > 0 {
		src = e.head
	}
	n := copy(b, src)
	if len(e.head) > 0 {
		e.head = e.head[n:]
	}
	e.read += int64(n)
	return n, nil
}

// Another member's update plugin that answers with headers without end
// makes the fetch fail at the header limit instead of buffering them.
func TestPeerAnswerHeadersAreBounded(t *testing.T) {
	for name, chunk := range map[string]string{
		"many headers":     strings.Repeat("a", 1000) + "\r\nX-Pad: ",
		"one endless line": strings.Repeat("a", 1000),
	} {
		t.Run(name, func(t *testing.T) {
			r := &endless{head: []byte("HTTP/1.1 200 OK\r\nX-Pad: "), chunk: []byte(chunk)}
			req, _ := http.NewRequest("GET", "http://update/v2/artifacts/sha256:00", nil)
			if _, err := readResponse(r, req); err == nil {
				t.Fatal("an answer with endless headers was accepted")
			}
			if r.read > maxResponseHeader+4096 {
				t.Fatalf("read %d bytes of headers, limit %d", r.read, maxResponseHeader)
			}
		})
	}
}

// Any member can publish Distributions, and every apply call costs Warren
// a reconcile of all of them: a pass must make one call, not one per
// Distribution (moving past one Warren no longer knows).
func TestPassAppliesOnce(t *testing.T) {
	dir, err := os.MkdirTemp("", "upd")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	ln, err := net.Listen("unix", filepath.Join(dir, "store.sock"))
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var asked []string
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/store/apply", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Distribution string `json:"distribution"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		asked = append(asked, body.Distribution)
		mu.Unlock()
		if body.Distribution == "sha256:gone" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(404)
			w.Write([]byte(`{"error":"no-target","detail":"no Distribution"}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"state":"not-accepted","artifacts":[]}`))
	})
	srv := &http.Server{Handler: mux}
	go srv.Serve(ln)
	defer srv.Close()
	p, err := New(Config{ProgramDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	view := []store.Entry{{Object: store.Object{Kind: "Distribution"}, Digest: "sha256:gone"}}
	for i := range 50 {
		view = append(view, store.Entry{Object: store.Object{Kind: "Distribution"}, Digest: fmt.Sprintf("sha256:d%d", i)})
	}
	p.pass(context.Background(), view)
	mu.Lock()
	defer mu.Unlock()
	if len(asked) != 2 || asked[0] != "sha256:gone" || asked[1] != "sha256:d0" {
		t.Fatalf("a pass over %d Distributions asked %d times: %v", len(view), len(asked), asked)
	}
}
