package daemon

import (
	"context"
	"net"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/supapi"
	"github.com/warren-mesh/warren-mesh/sdk/supervisor"
)

// reportedProgram runs a real supervisor API, has a supervisor report one
// running program started at since, and returns the program as the daemon
// shows it.
func reportedProgram(t *testing.T, since time.Time) ProgramStatus {
	t.Helper()
	socket := filepath.Join(t.TempDir(), "s.sock")
	ln, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	token := supervisor.Nonce()
	s := supapi.New(supapi.Config{Mesh: "mesh", Token: token, Launch: supervisor.Nonce()})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go s.Serve(ctx, ln)
	c := supervisor.NewClient(socket)
	defer c.Close()
	if _, err := c.Handshake(ctx, supervisor.Handshake{Name: "exec", Backend: "exec", Contract: supervisor.Contract, Token: token}); err != nil {
		t.Fatal(err)
	}
	report := supervisor.StatusReport{Instances: []supervisor.Status{{ID: "web", State: supervisor.StateRunning, Since: since, Spec: "d1"}}}
	if err := c.Do(ctx, http.MethodPut, "status", report, nil); err != nil {
		t.Fatal(err)
	}
	d := &Daemon{sup: s, programs: map[string]program{"web": {Name: "web", Enabled: true, Digest: "d1"}}}
	ps := d.Programs()
	if len(ps) != 1 || ps[0].State != supervisor.StateRunning {
		t.Fatalf("programs %+v", ps)
	}
	return ps[0]
}

// The status keeps the exact start the supervisor reported, and says when
// it was reported. A start cut to whole seconds made a program that crashes
// at once look to have run up to a second longer than it had.
func TestProgramStatusKeepsTheExactStartAndReportTime(t *testing.T) {
	since := time.Date(2026, 12, 5, 23, 12, 5, 900_000_000, time.UTC)
	before := time.Now()
	p := reportedProgram(t, since)
	if got, err := time.Parse(time.RFC3339Nano, p.Since); err != nil || !got.Equal(since) {
		t.Fatalf("since %q (%v), want %v", p.Since, err, since)
	}
	if p.reported.Before(before) || p.reported.After(time.Now()) {
		t.Fatalf("reported at %v, outside the test", p.reported)
	}
}

// ranHealthy and ownedProgramsRan are pinned with fixed times: the program
// must have been seen running for the window, as of its report, and a
// program the candidate changed must have started after its commit.
func TestProgramsRanForTheWindow(t *testing.T) {
	t0 := time.Date(2026, 12, 5, 23, 12, 5, 0, time.UTC)
	at := func(ms int) time.Time { return t0.Add(time.Duration(ms) * time.Millisecond) }
	prog := func(state string, startMs, reportMs int) ProgramStatus {
		return ProgramStatus{Name: "web", Enabled: true, State: state, Since: formatSince(at(startMs)), reported: at(reportMs)}
	}
	const window = time.Second
	key := object.Identity{Kind: object.KindProgram, Scope: "node", Name: "web"}.Key()
	objects := map[string]string{key: "x"}
	cases := []struct {
		name      string
		p         ProgramStatus
		now       time.Time
		changed   bool
		committed time.Time
		want      bool
	}{
		// Started at .9s: the window is not over at 1.1s whatever second it began in.
		{"short run", prog("running", 900, 1100), at(1100), false, time.Time{}, false},
		{"full window", prog("running", 900, 1900), at(1900), false, time.Time{}, true},
		// The report is old: the program may have exited after it.
		{"stale report", prog("running", 0, 400), at(5000), false, time.Time{}, false},
		{"fresh report on a long run", prog("running", 0, 4900), at(5000), false, time.Time{}, true},
		{"clock behind the report", prog("running", 0, 5000), at(900), false, time.Time{}, false},
		{"not running", prog("starting", 0, 5000), at(5000), false, time.Time{}, false},
		{"never reported", ProgramStatus{State: "running", Enabled: true, Since: formatSince(at(0))}, at(5000), false, time.Time{}, false},
		// The old version's process, started before the candidate committed.
		{"started before commit", prog("running", 100, 5000), at(5000), true, at(200), false},
		{"started after commit", prog("running", 300, 5000), at(5000), true, at(200), true},
		{"unchanged program may predate the commit", prog("running", 100, 5000), at(5000), false, at(200), true},
	}
	for _, c := range cases {
		changed := map[string]bool{}
		if c.changed {
			changed[key] = true
		}
		got := ownedProgramsRan(map[string]ProgramStatus{"web": c.p}, objects, c.now, window, changed, c.committed)
		if got != c.want {
			t.Errorf("%s: healthy %v, want %v", c.name, got, c.want)
		}
	}
	if ownedProgramsRan(map[string]ProgramStatus{}, objects, at(5000), window, nil, time.Time{}) {
		t.Error("a program the supervisor does not know counted as healthy")
	}
	off := ProgramStatus{Name: "web", Enabled: false}
	if !ownedProgramsRan(map[string]ProgramStatus{"web": off}, objects, at(5000), window, nil, time.Time{}) {
		t.Error("a disabled program blocked health")
	}
}
