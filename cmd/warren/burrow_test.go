package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/bundle"
	"github.com/warren-mesh/warren-mesh/internal/daemon"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
)

func TestTargetOutputRedactsAndSanitizes(t *testing.T) {
	secret := "wrn1." + strings.Repeat("s", 40)
	var out bytes.Buffer
	w := newTargetOutput(&out, secret, "", "tok")
	// The secret arrives split across writes, with terminal escapes, a
	// bidi override and a final line without a newline.
	for _, p := range []string{"one " + secret[:10], secret[10:] + " \x1b[2Jtwo\r\n", "tok\u202e\tthree"} {
		if _, err := w.Write([]byte(p)); err != nil {
			t.Fatal(err)
		}
	}
	w.Flush()
	want := "target: one [redacted] [2Jtwo\ntarget: [redacted]\tthree\n"
	if out.String() != want {
		t.Fatalf("got %q, want %q", out.String(), want)
	}

	// A huge line is cut without splitting a secret.
	out.Reset()
	w = newTargetOutput(&out, secret)
	long := strings.Repeat("x", maxOutputLine-5) + secret + "\n"
	for i := 0; i < len(long); i += 7 {
		_, _ = w.Write([]byte(long[i:min(i+7, len(long))]))
	}
	w.Flush()
	if strings.Contains(out.String(), "wrn1.") || strings.Count(out.String(), "[redacted]") != 1 {
		t.Fatalf("secret split across a cut: %q", out.String()[len(out.String())-80:])
	}
}

// fakeDaemon serves the two control endpoints burrow consults before it
// touches a link, so the resume decisions can be tested on their own.
type fakeDaemon struct {
	status   daemon.Status
	answer   redemption
	mu       sync.Mutex
	finished []string
	// ticket, if set, answers burrow-invite instead of answer.
	ticket func(token, link string, finish bool) redemption
}

func startFakeDaemon(t *testing.T, d *fakeDaemon) *client {
	t.Helper()
	base, err := os.MkdirTemp("", "bd-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(base) })
	// The control socket's directory and the base above it are private.
	dir := filepath.Join(base, "m")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	sock := filepath.Join(dir, "control.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/control/status", func(w http.ResponseWriter, r *http.Request) {
		d.mu.Lock()
		defer d.mu.Unlock()
		_ = json.NewEncoder(w).Encode(d.status)
	})
	mux.HandleFunc("POST /v1/control/burrow-invite", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Token, Link string
			Finish      bool
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		d.mu.Lock()
		defer d.mu.Unlock()
		if req.Finish {
			d.finished = append(d.finished, req.Token)
		}
		answer := d.answer
		if d.ticket != nil {
			answer = d.ticket(req.Token, req.Link, req.Finish)
		}
		_ = json.NewEncoder(w).Encode(answer)
	})
	mux.HandleFunc("GET /v1/control/objects", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"objects":[]}`))
	})
	mux.HandleFunc("GET /v1/control/manage/status", func(w http.ResponseWriter, r *http.Request) {
		d.mu.Lock()
		defer d.mu.Unlock()
		_ = json.NewEncoder(w).Encode(daemon.Status{Key: r.URL.Query().Get("node"), Mesh: d.status.Mesh})
	})
	srv := &http.Server{Handler: mux}
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })
	return &client{sock: sock}
}

const burrowTarget = "test@target.invalid"

func burrowSetup(t *testing.T, a burrowAttempt, d *fakeDaemon) (*client, daemon.InstallOptions, string) {
	t.Helper()
	d.status.Mesh, d.status.State, d.status.Key = "m", "active", "ed25519:sponsor"
	c := startFakeDaemon(t, d)
	state := t.TempDir()
	opt := daemon.InstallOptions{StateDir: state, RuntimeDir: t.TempDir()}
	id, _ := fsutil.SHA256Reader(strings.NewReader(burrowTarget))
	path := filepath.Join(state, "burrow", id+".json")
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	a.Mesh, a.Inviter, a.Target = "m", "ed25519:sponsor", burrowTarget
	if err := saveRecord(path, a); err != nil {
		t.Fatal(err)
	}
	return c, opt, path
}

const oldToken = "0000000000000000000000000000000000000000000000000000000000000001"

// With no bootstrap link in the fake status, a burrow that decided to start
// over stops here, after its resume decisions and before any link is used.
const noLink = "no bootstrap-capable link"

func TestBurrowRestartsExpiredNeverJoined(t *testing.T) {
	d := &fakeDaemon{answer: redemption{Found: true, Key: "ed25519:K", Expired: true}}
	c, opt, path := burrowSetup(t, burrowAttempt{Token: oldToken}, d)
	err := burrow(context.Background(), c, opt, burrowTarget, burrowFlags{})
	if err == nil || !strings.Contains(err.Error(), noLink) {
		t.Fatalf("burrow stayed stuck on the dead invite: %v", err)
	}
	a, _, _ := loadRecord[burrowAttempt](path)
	if a.Token == oldToken || a.Token == "" {
		t.Fatalf("no fresh token: %+v", a)
	}
	if len(d.finished) != 1 || d.finished[0] != oldToken {
		t.Fatalf("the old invite was not released: %v", d.finished)
	}
}

func TestBurrowKeepsExpiredInviteForMember(t *testing.T) {
	d := &fakeDaemon{answer: redemption{Found: true, Key: "ed25519:K", Expired: true, Active: true}}
	c, opt, path := burrowSetup(t, burrowAttempt{Token: oldToken}, d)
	_ = burrow(context.Background(), c, opt, burrowTarget, burrowFlags{})
	if a, _, _ := loadRecord[burrowAttempt](path); a.Token != oldToken {
		t.Fatalf("restarted an attempt whose key is a member: %+v", a)
	}
}

func TestBurrowRefusesNonMemberKey(t *testing.T) {
	d := &fakeDaemon{answer: redemption{}}
	d.status.Peers = []daemon.PeerStatus{{Key: "ed25519:old", Name: "t", Left: true}}
	c, opt, path := burrowSetup(t, burrowAttempt{Key: "ed25519:old"}, d)
	err := burrow(context.Background(), c, opt, burrowTarget, burrowFlags{})
	if err == nil || !strings.Contains(err.Error(), "not an active member") || !strings.Contains(err.Error(), "--restart") {
		t.Fatalf("want a refusal naming the state and --restart: %v", err)
	}
	if _, exists, _ := loadRecord[burrowAttempt](path); !exists {
		t.Fatal("the completed attempt was dropped without --restart")
	}
	if len(d.finished) != 0 {
		t.Fatalf("an invite was issued or released without --restart: %v", d.finished)
	}
	// Only an explicit restart begins a fresh attempt.
	err = burrow(context.Background(), c, opt, burrowTarget, burrowFlags{Restart: true})
	if err == nil || !strings.Contains(err.Error(), noLink) {
		t.Fatalf("--restart did not begin a new attempt: %v", err)
	}
}

func TestBurrowKeepsAttemptMemberOffline(t *testing.T) {
	d := &fakeDaemon{}
	d.status.Peers = []daemon.PeerStatus{{Key: "ed25519:old", Name: "t", Active: true}}
	c, opt, path := burrowSetup(t, burrowAttempt{Key: "ed25519:old"}, d)
	err := burrow(context.Background(), c, opt, burrowTarget, burrowFlags{})
	if err == nil || !strings.Contains(err.Error(), "offline") || strings.Contains(err.Error(), "--restart") {
		t.Fatalf("want an offline error without a restart hint: %v", err)
	}
	if _, exists, _ := loadRecord[burrowAttempt](path); !exists {
		t.Fatal("record dropped for an active member")
	}
}

func TestBurrowReconfirmsWithoutInviteRow(t *testing.T) {
	d := &fakeDaemon{answer: redemption{}} // the retained row was pruned
	d.status.Peers = []daemon.PeerStatus{{Key: "ed25519:old", Name: "t", Active: true, Up: true}}
	c, opt, _ := burrowSetup(t, burrowAttempt{Key: "ed25519:old", Unmanaged: true}, d)
	if err := burrow(context.Background(), c, opt, burrowTarget, burrowFlags{Unmanaged: true}); err != nil {
		t.Fatalf("a completed attempt needs no invite row: %v", err)
	}
}

func TestBurrowSkipsRevokedSponsoredKey(t *testing.T) {
	d := &fakeDaemon{answer: redemption{Found: true, Key: "ed25519:K", Expired: true, Sponsored: true}}
	c, opt, path := burrowSetup(t, burrowAttempt{Token: oldToken}, d)
	err := burrow(context.Background(), c, opt, burrowTarget, burrowFlags{})
	if err == nil || !strings.Contains(err.Error(), "--restart") {
		t.Fatalf("want a refusal pointing at --restart: %v", err)
	}
	if a, _, _ := loadRecord[burrowAttempt](path); a.Token != oldToken || len(d.finished) != 0 {
		t.Fatalf("a revoked key's attempt was restarted: %+v %v", a, d.finished)
	}
}

func TestBurrowRestartReleasesAttempt(t *testing.T) {
	d := &fakeDaemon{answer: redemption{Found: true, Key: "ed25519:K", Up: true, Active: true}}
	// The recorded options differ from the new ones: restart ignores them.
	c, opt, path := burrowSetup(t, burrowAttempt{Token: oldToken, Preset: "old"}, d)
	_ = path
	err := burrow(context.Background(), c, opt, burrowTarget, burrowFlags{Restart: true})
	if err == nil || !strings.Contains(err.Error(), noLink) {
		t.Fatalf("restart did not begin a new attempt: %v", err)
	}
	if len(d.finished) != 1 || d.finished[0] != oldToken {
		t.Fatalf("the invite was not dropped: %v", d.finished)
	}
}

func TestTargetOutputStripsBeforeRedacting(t *testing.T) {
	secret := "wrn1." + strings.Repeat("s", 40)
	// Escape, bidi and zero-width characters inside the secret must not
	// hide it from redaction and then vanish, leaving the invite intact.
	for _, noise := range []string{"\x1b", "\u202e", "\u200b\x1b\u2066\x07", "\x00\r"} {
		var out bytes.Buffer
		w := newTargetOutput(&out, secret)
		mixed := secret[:6] + noise + secret[6:20] + noise + secret[20:]
		_, _ = w.Write([]byte("a " + mixed + " b\n"))
		_, _ = w.Write([]byte(mixed)) // and unterminated
		w.Flush()
		if strings.Contains(out.String(), "wrn1.") || strings.Count(out.String(), "[redacted]") != 2 {
			t.Fatalf("noise %q: %q", noise, out.String())
		}
	}
}

func TestTargetOutputCutKeepsSecretWhole(t *testing.T) {
	secret := "wrn1." + strings.Repeat("s", 40)
	// Put the secret at every offset around the cut boundary, written in
	// one piece and in small pieces, and also split by control characters.
	for _, noisy := range []bool{false, true} {
		for off := maxOutputLine - len(secret) - 12; off <= maxOutputLine+2; off++ {
			s := secret
			if noisy {
				s = secret[:9] + "\x1b\u202e" + secret[9:]
			}
			in := strings.Repeat("x", off) + s
			for _, step := range []int{len(in), 4099} {
				var out bytes.Buffer
				w := newTargetOutput(&out, secret)
				for i := 0; i < len(in); i += step {
					_, _ = w.Write([]byte(in[i:min(i+step, len(in))]))
				}
				w.Flush()
				if strings.Contains(out.String(), "wrn1.") || strings.Count(out.String(), "[redacted]") != 1 {
					got := out.String()
					t.Fatalf("offset %d step %d noisy %v: %q", off, step, noisy, got[max(0, len(got)-120):])
				}
			}
		}
	}
}

func TestSanitizedWriterDropsControls(t *testing.T) {
	var out bytes.Buffer
	w := newSanitizedWriter(&out)
	// Escapes, a bidi override, a carriage return and a multi-byte
	// character split across two writes.
	in := "line one\x1b[2J\ttab \u202e\r\nsm\xc3"
	for _, p := range []string{in, "\xb8rrebr\xc3\xb8d\x00\nlast"} {
		if n, err := w.Write([]byte(p)); err != nil || n != len(p) {
			t.Fatalf("write: %d %v", n, err)
		}
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	if want := "line one[2J\ttab \nsmørrebrød\nlast"; out.String() != want {
		t.Fatalf("got %q, want %q", out.String(), want)
	}
}

const hostile = "\x1b[2J\x1b[31mfake\u202e\u009b"

func TestFatalTextCleansRemoteErrorDetails(t *testing.T) {
	err := fmt.Errorf("%w; retry", &upgrade.Error{Status: 403, Code: "denied", Detail: hostile})
	got := fatalText(err)
	if strings.ContainsAny(got, "\x1b\u202e\u009b") || !strings.Contains(got, "fake") {
		t.Fatalf("raw remote detail reached the terminal: %q", got)
	}
	// The refusal path in do prints code and detail itself.
	got = fatalText(fmt.Errorf("%s: %s", "denied", hostile))
	if strings.ContainsAny(got, "\x1b\u202e\u009b") {
		t.Fatalf("raw detail: %q", got)
	}
}

func TestRemoteJSONIsCleaned(t *testing.T) {
	got := renderJSON(map[string]string{"node": "a" + hostile})
	if strings.ContainsAny(got, "\x1b\u202e\u009b") || !strings.Contains(got, `"node"`) {
		t.Fatalf("remote status JSON not cleaned: %q", got)
	}
}

func TestBurrowRefusesOlderPreset(t *testing.T) {
	if err := checkBurrowPreset("0.1.0", "0.2.0"); !errors.Is(err, bundle.ErrDowngrade) {
		t.Fatalf("an older preset passed: %v", err)
	}
	for _, v := range []string{"0.2.0", "0.2.1", "1.0.0"} {
		if err := checkBurrowPreset(v, "0.2.0"); err != nil {
			t.Fatalf("%s refused: %v", v, err)
		}
	}
	if err := checkBurrowPreset("junk", "0.2.0"); err == nil {
		t.Fatal("an invalid version passed")
	}
}
