package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/bundle"
	"github.com/warren-mesh/warren-mesh/internal/burrowproof"
	"github.com/warren-mesh/warren-mesh/internal/daemon"
	"github.com/warren-mesh/warren-mesh/internal/nodekey"
	"github.com/warren-mesh/warren-mesh/internal/preset"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/link/bootstrap"
	"github.com/warren-mesh/warren-mesh/sdk/go/version"
)

// fakeTarget is a bootstrap link whose "target" is a function: it gets the
// installer's command line and invite and writes the installer's output.
type fakeTarget struct {
	mu   sync.Mutex
	runs int
	run  func(args map[string]string, invite string, out io.Writer) error
}

func (f *fakeTarget) Probe(context.Context, string) (string, error) { return "linux/amd64", nil }

func (f *fakeTarget) Run(_ context.Context, r bootstrap.Run, _ string, stdin io.Reader, out io.Writer) error {
	invite, _ := io.ReadAll(stdin)
	args := map[string]string{}
	for i := 1; i+1 < len(r.Command); i++ {
		if strings.HasPrefix(r.Command[i], "--") && !strings.HasPrefix(r.Command[i+1], "--") {
			args[r.Command[i]] = r.Command[i+1]
		}
	}
	f.mu.Lock()
	f.runs++
	run := f.run
	f.mu.Unlock()
	return run(args, string(invite), out)
}

// proofLine is what an installed target holding k prints for a run.
func proofLine(k *nodekey.Key, mesh string, args map[string]string) string {
	target, _ := burrowproof.DecodeTarget(args["--burrow-target"])
	return burrowproof.Line(k.Fingerprint(), burrowproof.Sign(k, mesh, target, args["--burrow-inviter"], args["--burrow-nonce"]))
}

func throwawayKey(t *testing.T) *nodekey.Key {
	t.Helper()
	k, err := nodekey.Load(filepath.Join(t.TempDir(), "node.key"))
	if err != nil {
		t.Fatal(err)
	}
	return k
}

// proofHarness is a burrow against a fake daemon and a fake bootstrap link,
// with a throwaway signed preset over dummy artifacts.
type proofHarness struct {
	d      *fakeDaemon
	c      *client
	opt    daemon.InstallOptions
	path   string
	target *fakeTarget
	flags  burrowFlags
	tokens map[string]redemption // the daemon's invite rows by token
	digest string                // of the preset
}

func newProofHarness(t *testing.T, a burrowAttempt) *proofHarness {
	t.Helper()
	old := burrowWait
	burrowWait = 2 * time.Second
	t.Cleanup(func() { burrowWait = old })
	h := &proofHarness{d: &fakeDaemon{}, target: &fakeTarget{}, tokens: map[string]redemption{}}
	h.d.status.Links = map[string]daemon.LinkStatus{"boot": {Program: "fakeboot", Up: true, Address: "127.0.0.1:1",
		Capabilities: []string{bootstrap.Capability}}}
	h.d.ticket = func(token, link string, finish bool) redemption {
		r, ok := h.tokens[token]
		if link != "" && !ok {
			r = redemption{Found: true}
			h.tokens[token] = r
		}
		if link != "" {
			r.Code = "wrn1.fake-invite-for-" + token[:8]
		}
		if finish {
			delete(h.tokens, token)
		}
		return r
	}
	h.c, h.opt, h.path = burrowSetup(t, a, h.d)
	base, err := os.MkdirTemp("", "bp-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(base) })
	runtime := filepath.Join(base, "m") // under a private base, as a mesh's runtime directory is
	h.opt.RuntimeDir, h.opt.LibDir = runtime, filepath.Join(t.TempDir(), "lib")
	dir := filepath.Join(runtime, "programs", "fakeboot")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("unix", filepath.Join(dir, "dial.sock"))
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: bootstrap.Handler(h.target)}
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })

	// Dummy artifacts and a preset signed by a throwaway key.
	bins := t.TempDir()
	for _, name := range []string{"warren", "warren-exec", "warren-link-tcp", "warren-link-ssh", "warren-link-wireguard-netstack", "warren-tailscale", "warren-update"} {
		if err := os.WriteFile(filepath.Join(bins, name), []byte("fake "+name), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := preset.Build("linux-exec", "linux/amd64", version.Release, bins)
	if err != nil {
		t.Fatal(err)
	}
	pub, private, err := bundle.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	sig, err := bundle.Sign(private, raw, "throwaway test key")
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "target.yaml")
	if err := os.WriteFile(file, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file+".minisig", sig, 0o600); err != nil {
		t.Fatal(err)
	}
	h.flags = burrowFlags{Preset: file, Artifacts: bins, Trust: []string{pub}, Unmanaged: a.Unmanaged}
	h.digest, _ = fsutil.SHA256Reader(bytes.NewReader(raw))
	return h
}

// unfinished rewrites the record as an attempt that this harness's burrow
// options continue, with token.
func (h *proofHarness) unfinished(t *testing.T, token string) {
	t.Helper()
	a := burrowAttempt{Mesh: "m", Inviter: "ed25519:sponsor", Target: burrowTarget, Via: "boot", Link: "boot",
		Preset: h.flags.Preset, Digest: h.digest, Token: token, Unmanaged: h.flags.Unmanaged}
	if err := saveRecord(h.path, a); err != nil {
		t.Fatal(err)
	}
}

// fresh removes the record: the next burrow is a new attempt.
func (h *proofHarness) fresh(t *testing.T) {
	t.Helper()
	if err := os.Remove(h.path); err != nil {
		t.Fatal(err)
	}
}

// redeem makes key the redeemer of token's invite, admitted and up.
func (h *proofHarness) redeem(token, key string) {
	h.tokens[token] = redemption{Found: true, Key: key, Active: true, Up: true, Sponsored: true}
	h.peer(key, true, true)
}

// peer sets what the daemon's status says of key. Called with d.mu held
// from a target run, or before the burrow.
func (h *proofHarness) peer(key string, active, up bool) {
	for i, p := range h.d.status.Peers {
		if p.Key == key {
			h.d.status.Peers[i].Active, h.d.status.Peers[i].Up = active, up
			return
		}
	}
	h.d.status.Peers = append(h.d.status.Peers, daemon.PeerStatus{Key: key, Name: "t", Active: active, Up: up})
}

func (h *proofHarness) burrow(restart bool) error {
	f := h.flags
	f.Restart = restart
	return burrow(context.Background(), h.c, h.opt, burrowTarget, f)
}

func (h *proofHarness) record(t *testing.T) burrowAttempt {
	t.Helper()
	a, ok, err := loadRecord[burrowAttempt](h.path)
	if err != nil || !ok {
		t.Fatalf("no attempt record: %v", err)
	}
	return a
}

// token is the current attempt's token, as the target's run sees it.
func (h *proofHarness) token(t *testing.T) string { return h.record(t).Token }

// --restart on a host that is installed and live: the installer does not
// join again, the target proves its key, and that key is recorded.
func TestBurrowRestartSucceedsByProof(t *testing.T) {
	k := throwawayKey(t)
	h := newProofHarness(t, burrowAttempt{Key: k.Fingerprint()})
	h.peer(k.Fingerprint(), true, true)
	h.target.run = func(args map[string]string, _ string, out io.Writer) error {
		_, err := fmt.Fprintln(out, "installed t ("+k.Fingerprint()+")\n"+proofLine(k, "m", args))
		return err
	}
	if err := h.burrow(true); err != nil {
		t.Fatalf("restart on a live installed target: %v", err)
	}
	if a := h.record(t); a.Key != k.Fingerprint() || a.Token != "" {
		t.Fatalf("attempt not completed by proof: %+v", a)
	}
	// The managed path reads the target's status too.
	h.flags.Unmanaged = false
	h.d.status.Peers = nil
	h.peer(k.Fingerprint(), true, true)
	if err := saveRecord(h.path, burrowAttempt{Mesh: "m", Inviter: "ed25519:sponsor", Target: burrowTarget, Key: k.Fingerprint()}); err != nil {
		t.Fatal(err)
	}
	if err := h.burrow(true); err != nil {
		t.Fatalf("managed restart: %v", err)
	}
}

// A never-completed attempt whose key redeemed the invite and is up, then
// --restart: the fresh invite is never redeemed, the proof decides. The same
// holds when the old invite row was pruned and the attempt restarts itself.
func TestBurrowUncompletedAttemptProof(t *testing.T) {
	k := throwawayKey(t)
	prove := func(args map[string]string, _ string, out io.Writer) error {
		_, err := fmt.Fprintln(out, proofLine(k, "m", args))
		return err
	}
	t.Run("restart", func(t *testing.T) {
		h := newProofHarness(t, burrowAttempt{Token: oldToken, Unmanaged: true})
		h.tokens[oldToken] = redemption{Found: true, Key: k.Fingerprint(), Active: true, Sponsored: true}
		h.peer(k.Fingerprint(), true, true)
		h.target.run = prove
		if err := h.burrow(true); err != nil {
			t.Fatalf("restart of a never-completed attempt: %v", err)
		}
		if a := h.record(t); a.Key != k.Fingerprint() {
			t.Fatalf("attempt: %+v", a)
		}
	})
	t.Run("pruned row", func(t *testing.T) {
		h := newProofHarness(t, burrowAttempt{Unmanaged: true})
		h.unfinished(t, oldToken)
		h.peer(k.Fingerprint(), true, true) // the row for oldToken is gone
		h.target.run = prove
		if err := h.burrow(false); err != nil {
			t.Fatalf("auto-restart after the row was pruned: %v", err)
		}
		if a := h.record(t); a.Key != k.Fingerprint() || a.Token != "" {
			t.Fatalf("attempt: %+v", a)
		}
	})
}

// After --restart the run fails, or the target says nothing; a rerun
// without --restart does not succeed just because the old key is up.
func TestBurrowRerunNeedsProof(t *testing.T) {
	old := throwawayKey(t)
	for name, run := range map[string]func(map[string]string, string, io.Writer) error{
		"send fails": func(map[string]string, string, io.Writer) error { return errors.New("exit 1") },
		"no proof": func(_ map[string]string, _ string, out io.Writer) error {
			_, err := io.WriteString(out, "ok\n")
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := newProofHarness(t, burrowAttempt{Key: old.Fingerprint(), Unmanaged: true})
			h.peer(old.Fingerprint(), true, true)
			h.target.run = run
			if err := h.burrow(true); err == nil {
				t.Fatal("a run without proof succeeded")
			}
			if err := h.burrow(false); err == nil {
				t.Fatal("a rerun succeeded on the old key alone")
			}
			if a := h.record(t); a.Key != "" {
				t.Fatalf("a key was recorded without proof: %+v", a)
			}
		})
	}
}

// The target name now points at another machine while the old host is up.
// The new machine joins with the fresh invite and proves its own key: that
// key is recorded, not the old one.
func TestBurrowRecordsNewKey(t *testing.T) {
	oldKey, newKey := throwawayKey(t), throwawayKey(t)
	h := newProofHarness(t, burrowAttempt{Key: oldKey.Fingerprint(), Unmanaged: true})
	h.peer(oldKey.Fingerprint(), true, true)
	h.target.run = func(args map[string]string, _ string, out io.Writer) error {
		h.d.mu.Lock()
		h.redeem(h.token(t), newKey.Fingerprint())
		h.d.mu.Unlock()
		_, err := fmt.Fprintln(out, proofLine(newKey, "m", args))
		return err
	}
	if err := h.burrow(true); err != nil {
		t.Fatal(err)
	}
	if a := h.record(t); a.Key != newKey.Fingerprint() {
		t.Fatalf("recorded %s, want the new machine's %s", a.Key, newKey.Fingerprint())
	}
}

// A redeemed key and a proven key that differ are refused, naming both. A
// proof by a key that is not an active member is no success.
func TestBurrowRefusesMismatchedOrInactiveKeys(t *testing.T) {
	t.Run("mismatch", func(t *testing.T) {
		redeemer, prover := throwawayKey(t), throwawayKey(t)
		h := newProofHarness(t, burrowAttempt{Unmanaged: true})
		h.fresh(t)
		h.peer(prover.Fingerprint(), true, true)
		h.target.run = func(args map[string]string, _ string, out io.Writer) error {
			h.d.mu.Lock()
			h.redeem(h.token(t), redeemer.Fingerprint())
			h.d.mu.Unlock()
			_, err := fmt.Fprintln(out, proofLine(prover, "m", args))
			return err
		}
		err := h.burrow(false)
		if err == nil || !strings.Contains(err.Error(), redeemer.Fingerprint()) || !strings.Contains(err.Error(), prover.Fingerprint()) {
			t.Fatalf("want a refusal naming both keys: %v", err)
		}
		if a := h.record(t); a.Key != "" {
			t.Fatalf("a key was recorded: %+v", a)
		}
	})
	t.Run("two proven keys", func(t *testing.T) {
		one, two := throwawayKey(t), throwawayKey(t)
		h := newProofHarness(t, burrowAttempt{Unmanaged: true})
		h.fresh(t)
		h.peer(one.Fingerprint(), true, true)
		h.peer(two.Fingerprint(), true, true)
		h.target.run = func(args map[string]string, _ string, out io.Writer) error {
			fmt.Fprintln(out, proofLine(one, "m", args))
			_, err := fmt.Fprintln(out, proofLine(two, "m", args))
			return err
		}
		err := h.burrow(false)
		if err == nil || !strings.Contains(err.Error(), one.Fingerprint()) || !strings.Contains(err.Error(), two.Fingerprint()) {
			t.Fatalf("want a refusal naming both proven keys: %v", err)
		}
		if a := h.record(t); a.Key != "" {
			t.Fatalf("a key was recorded: %+v", a)
		}
	})
	t.Run("revoked", func(t *testing.T) {
		k := throwawayKey(t)
		h := newProofHarness(t, burrowAttempt{Key: k.Fingerprint(), Unmanaged: true})
		h.peer(k.Fingerprint(), false, false)
		h.target.run = func(args map[string]string, _ string, out io.Writer) error {
			_, err := fmt.Fprintln(out, proofLine(k, "m", args))
			return err
		}
		err := h.burrow(true)
		if err == nil || !strings.Contains(err.Error(), "not an active member") {
			t.Fatalf("want a refusal for an inactive key: %v", err)
		}
		if a := h.record(t); a.Key != "" {
			t.Fatalf("a key was recorded: %+v", a)
		}
	})
}

// A hostile target floods its output with proof-like lines. Only the first
// burrowproof.MaxLines well-formed ones are kept, and only a key the
// target holds verifies.
func TestBurrowProofLinesAreBounded(t *testing.T) {
	own, claimed := throwawayKey(t), throwawayKey(t)
	hostile := func(args map[string]string, out io.Writer, ownFirst bool) {
		target, _ := burrowproof.DecodeTarget(args["--burrow-target"])
		good := proofLine(own, "m", args)
		// The claimed key's line, signed by the target's own key.
		forged := burrowproof.Line(claimed.Fingerprint(), burrowproof.Sign(own, "m", target, args["--burrow-inviter"], args["--burrow-nonce"]))
		wrongNonce := burrowproof.Line(own.Fingerprint(), burrowproof.Sign(own, "m", target, args["--burrow-inviter"], strings.Repeat("0", 64)))
		if ownFirst {
			fmt.Fprintln(out, forged)
			fmt.Fprintln(out, good)
		}
		for i := 0; i < 2000; i++ {
			fmt.Fprintln(out, burrowproof.LineTag+" junk "+strings.Repeat("x", i%90))
			fmt.Fprintln(out, forged)
			fmt.Fprintln(out, wrongNonce)
		}
		fmt.Fprintln(out, good)
	}
	t.Run("first lines", func(t *testing.T) {
		h := newProofHarness(t, burrowAttempt{Unmanaged: true})
		h.fresh(t)
		h.peer(own.Fingerprint(), true, true)
		h.peer(claimed.Fingerprint(), true, true)
		h.target.run = func(args map[string]string, _ string, out io.Writer) error { hostile(args, out, true); return nil }
		if err := h.burrow(false); err != nil {
			t.Fatal(err)
		}
		if a := h.record(t); a.Key != own.Fingerprint() {
			t.Fatalf("recorded %s, want the key the target holds", a.Key)
		}
	})
	t.Run("after the limit", func(t *testing.T) {
		h := newProofHarness(t, burrowAttempt{Unmanaged: true})
		h.fresh(t)
		h.peer(own.Fingerprint(), true, true)
		h.peer(claimed.Fingerprint(), true, true)
		h.target.run = func(args map[string]string, _ string, out io.Writer) error { hostile(args, out, false); return nil }
		if err := h.burrow(false); err == nil || !strings.Contains(err.Error(), "nor proved a key") {
			t.Fatalf("a proof past the limit was looked at: %v", err)
		}
	})
	// The kept lines are bounded however many come.
	var sink bytes.Buffer
	w := newTargetOutput(&sink)
	line := burrowproof.Line(own.Fingerprint(), burrowproof.Sign(own, "m", "t", claimed.Fingerprint(), strings.Repeat("0", 64)))
	for i := 0; i < 10000; i++ {
		_, _ = io.WriteString(w, line+"\n")
	}
	if len(w.proofs) != burrowproof.MaxLines {
		t.Fatalf("kept %d proof lines", len(w.proofs))
	}
	// Proof lines are read after cleaning: control and format characters
	// are dropped first.
	w = newTargetOutput(&sink)
	_, _ = io.WriteString(w, "\x07\u200b"+line+"\r\n")
	if len(w.proofs) != 1 {
		t.Fatal("a cleaned proof line was not read")
	}
}

// A target whose running warren predates the proof endpoint gets a clear
// error, not a wait.
func TestInstallerReportsOldTarget(t *testing.T) {
	d := &fakeDaemon{}
	c := startFakeDaemon(t, d) // no burrow-proof route: 404, as an old warren answers
	args := burrowProofArgs{Nonce: strings.Repeat("a", 64), Target: burrowTarget, Inviter: "ed25519:1oKXnZdm46yLPZbIekRVALEnVcbcAjU30jiTI66DmR0"}
	start := time.Now()
	err := printBurrowProof(context.Background(), c, args)
	if !errors.Is(err, errOldTarget) || !strings.Contains(err.Error(), "too old to prove its key") {
		t.Fatalf("want the too-old error: %v", err)
	}
	if time.Since(start) > 5*time.Second {
		t.Fatal("the installer waited")
	}
	if err := printBurrowProof(context.Background(), c, burrowProofArgs{}); err != nil {
		t.Fatalf("an install not run by burrow asked for a proof: %v", err)
	}
	enc := burrowProofArgs{Nonce: args.Nonce, Target: burrowproof.EncodeTarget(burrowTarget), Inviter: args.Inviter}
	if err := enc.check(); err != nil || enc.Target != burrowTarget {
		t.Fatalf("check: %v %q", err, enc.Target)
	}
	for _, bad := range []burrowProofArgs{{Nonce: args.Nonce}, {Nonce: "x", Target: enc.Target, Inviter: args.Inviter},
		{Nonce: args.Nonce, Target: "!!", Inviter: args.Inviter}, {Nonce: args.Nonce, Target: enc.Target, Inviter: "k"}} {
		if err := bad.check(); err == nil {
			t.Errorf("%+v passed", bad)
		}
	}
}

// A record written by the earlier version, with a Prev key that is up,
// loads; the key is ignored and gives no success without proof.
func TestBurrowIgnoresOldPrevKey(t *testing.T) {
	old := throwawayKey(t)
	h := newProofHarness(t, burrowAttempt{Unmanaged: true})
	h.unfinished(t, oldToken)
	raw, err := os.ReadFile(h.path)
	if err != nil {
		t.Fatal(err)
	}
	raw = bytes.Replace(raw, []byte(`"Key":""`), []byte(`"Key":"","Prev":"`+old.Fingerprint()+`"`), 1)
	if !bytes.Contains(raw, []byte("Prev")) {
		t.Fatal("could not write the old record")
	}
	if err := os.WriteFile(h.path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	h.tokens[oldToken] = redemption{Found: true}
	h.peer(old.Fingerprint(), true, true)
	h.target.run = func(map[string]string, string, io.Writer) error { return nil }
	if err := h.burrow(false); err == nil {
		t.Fatal("an old record's Prev key completed the attempt")
	}
	if a := h.record(t); a.Key != "" || a.Token != oldToken {
		t.Fatalf("attempt: %+v", a)
	}
}
