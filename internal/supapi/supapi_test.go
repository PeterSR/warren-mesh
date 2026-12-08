package supapi

import (
	"context"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
)

func TestSeedSessionAndDesired(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "s.sock")
	ln, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	token, nonce := supervisor.Nonce(), supervisor.Nonce()
	s := New(Config{Mesh: "mesh", Token: token, Launch: nonce, Independent: func(name string) bool { return name == "monitor" }})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go s.Serve(ctx, ln)
	client := supervisor.NewClient(socket)
	defer client.Close()
	req := supervisor.Handshake{Name: "exec", Backend: "exec", Contract: 1, Token: token}
	if _, err := client.Handshake(ctx, req); err == nil || !strings.Contains(err.Error(), "426") {
		t.Fatalf("v1: %v", err)
	}
	req.Contract = supervisor.Contract
	req.Token = ""
	if _, err := client.Handshake(ctx, req); err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("independent: %v", err)
	}
	req.Token = token
	if hello, err := client.Handshake(ctx, req); err != nil || hello.Launch != nonce || hello.Mesh != "mesh" {
		t.Fatalf("handshake: %+v %v", hello, err)
	}
	if err := client.Do(ctx, http.MethodGet, "desired", nil, nil); err == nil || !strings.Contains(err.Error(), "503") {
		t.Fatalf("premature desire: %v", err)
	}
	s.SetDesired(nil)
	var desired supervisor.Desired
	if err := client.Do(ctx, http.MethodGet, "desired", nil, &desired); err != nil || desired.Programs == nil {
		t.Fatalf("desired: %+v %v", desired, err)
	}
	s.SetDesired([]supervisor.Program{{Name: "large", Spec: supervisor.ProgramSpec{
		Env: map[string]string{"VALUE": strings.Repeat("x", 32<<10)},
	}}})
	if err := client.Do(ctx, http.MethodGet, "desired", nil, &desired); err != nil || len(desired.Programs) != 1 {
		t.Fatalf("chunked desired: %v", err)
	}
	report := supervisor.StatusReport{Instances: []supervisor.Status{}}
	if err := client.Do(ctx, http.MethodPut, "status", report, nil); err != nil {
		t.Fatalf("session after chunked desired: %v", err)
	}
	other := supervisor.NewClient(socket)
	defer other.Close()
	other.Session = client.Session
	if err := other.Do(ctx, http.MethodGet, "desired", nil, nil); err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("replayed session on another connection: %v", err)
	}
	req.Name, req.Token = "monitor", ""
	hello, err := other.Handshake(ctx, req)
	if err != nil || !hello.Independent || hello.Launch != "" {
		t.Fatalf("independent registration: %+v %v", hello, err)
	}
	if err := other.Do(ctx, http.MethodPut, "status", supervisor.StatusReport{Instances: []supervisor.Status{}}, nil); err == nil {
		t.Fatal("independent registration reported primary status")
	}
	if name := s.Supervisor(); name != "exec" {
		t.Fatalf("independent registration replaced %q", name)
	}

}

// stopping and ended describe an instance, never a program as a whole, and
// an ended instance never stands for its program.
func TestStoppingAndEndedStates(t *testing.T) {
	nonce := supervisor.Nonce()
	inst := func(state string) supervisor.Status {
		return supervisor.Status{ID: "app", Instance: "i1", Launch: nonce, State: state}
	}
	for _, state := range []string{supervisor.StateStopping, supervisor.StateEnded} {
		if !validStatus([]supervisor.Status{inst(state)}) {
			t.Errorf("an instance %s was refused", state)
		}
		if validStatus([]supervisor.Status{{ID: "app", State: state}}) {
			t.Errorf("a program %s without an instance was accepted", state)
		}
		current := inst(state)
		current.Current = true
		if validStatus([]supervisor.Status{current}) {
			t.Errorf("a current %s instance was accepted", state)
		}
	}
	s := New(Config{})
	s.status = []supervisor.Status{inst(supervisor.StateEnded), {ID: "app", State: supervisor.StateFailed}}
	if st := s.Status()["app"]; st.State != supervisor.StateFailed {
		t.Fatalf("an ended instance stood for its program: %+v", st)
	}
	if got := s.Instances(); len(got) != 1 || got[0].State != supervisor.StateFailed {
		t.Fatalf("instances: %+v", got)
	}
}

// Wrap sees every request the server answers, so the daemon can count them
// as work its Close waits for.
func TestWrapSeesEveryRequest(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "s.sock")
	ln, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	var seen atomic.Int32
	s := New(Config{Wrap: func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			seen.Add(1)
			h.ServeHTTP(w, r)
		})
	}})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go s.Serve(ctx, ln)
	client := supervisor.NewClient(socket)
	defer client.Close()
	_ = client.Do(ctx, http.MethodGet, "desired", nil, nil)
	if seen.Load() == 0 {
		t.Fatal("the wrapper did not see the request")
	}
}
