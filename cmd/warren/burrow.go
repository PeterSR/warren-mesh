package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/warren-mesh/warren-mesh/internal/artifact"
	"github.com/warren-mesh/warren-mesh/internal/bundle"
	"github.com/warren-mesh/warren-mesh/internal/burrowproof"
	"github.com/warren-mesh/warren-mesh/internal/daemon"
	"github.com/warren-mesh/warren-mesh/internal/linkapi"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/preset"
	"github.com/warren-mesh/warren-mesh/internal/termsafe"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/link/bootstrap"
	"github.com/warren-mesh/warren-mesh/sdk/go/version"
)

type burrowFlags struct {
	Via, Link, Preset, SHA256, Artifacts, Node string
	// ViaConfig is a file served as the config of the temporary link of an
	// absolute Via.
	ViaConfig          string
	Trust              []string
	Unmanaged, Restart bool
	// LinkConfigs replace the config of the named Links on the target, as
	// install's --link-config does for this node.
	LinkConfigs map[string]json.RawMessage
}

// burrowAttempt is the durable record of a burrow of one target. Key is
// set once the target proved membership with it. (Records written by an
// earlier version may carry a "Prev" key; it is ignored.)
type burrowAttempt struct {
	Mesh, Inviter, Target, Via, Link, Name, Preset, Digest, Token, Key string
	Unmanaged                                                          bool
}

// burrowWait is how long a burrow waits, after the installer ran, for the
// target's key to come up as a member.
var burrowWait = 45 * time.Second

type redemption struct {
	Code, Key                             string
	Found, Up, Active, Expired, Sponsored bool
}

// burrowInstallArgs is the command a burrow runs on the target: the target's
// own binary, from the preset, installs and joins. A test pins it to the
// command table.
var burrowInstallArgs = []string{"node", "install"}

func burrow(ctx context.Context, c *client, opt daemon.InstallOptions, target string, f burrowFlags) error {
	if err := (&bootstrap.Probe{Target: target}).Validate(); err != nil {
		return err
	}
	if _, err := artifact.ParseRef("sha256:" + f.SHA256); f.SHA256 != "" && err != nil {
		return errors.New("--sha256 expects 64 lowercase hex digits")
	}
	if f.Node != "" && object.ValidName(object.KindProgram, f.Node) != nil {
		return errors.New("--node expects a valid node name")
	}
	var status daemon.Status
	if err := c.call(ctx, http.MethodGet, "/v1/control/status", nil, &status); err != nil { // output:ok reads the answer for its own logic and prints none of it
		return err
	}
	if status.Mesh == "" || status.State != "active" {
		return errors.New("burrow needs a local active mesh member")
	}
	dir := filepath.Join(opt.StateDir, "burrow")
	id, _ := fsutil.SHA256Reader(strings.NewReader(target))
	unlock, err := localLock(dir, id+".lock")
	if err != nil {
		return err
	}
	defer unlock()
	path := filepath.Join(dir, id+".json")
	attempt, exists, err := loadRecord[burrowAttempt](path)
	if err != nil {
		return err
	}
	if exists && f.Restart {
		if err := releaseBurrow(ctx, c, attempt); err != nil {
			return err
		}
		attempt, exists = burrowAttempt{}, false
	}
	if exists {
		if attempt.Mesh != status.Mesh || attempt.Inviter != status.Key || attempt.Target != target ||
			attempt.Preset != f.Preset || (f.SHA256 != "" && f.SHA256 != attempt.Digest) || attempt.Unmanaged != f.Unmanaged || attempt.Name != f.Node ||
			(f.Via != "" && f.Via != attempt.Via) || (f.Link != "" && f.Link != attempt.Link) {
			return errors.New("this target has a different burrow attempt; repeat the original options, or pass --restart")
		}
		if done, err := resumeBurrow(ctx, c, status, path, &attempt); err != nil || done {
			return err
		}
		f.Via, f.Link = attempt.Via, attempt.Link
	}
	via, err := bootstrapLink(status, f.Via)
	if err != nil {
		return err
	}
	joinLink, err := inviteLink(status, f.Link, via)
	if err != nil {
		return err
	}
	var socket string
	if filepath.IsAbs(via) {
		var closeLink func()
		socket, closeLink, err = temporaryLink(ctx, opt.RuntimeDir, via, f.ViaConfig)
		if err != nil {
			return err
		}
		defer closeLink()
	} else {
		prog := status.Links[via].Program
		if object.ValidName(object.KindProgram, prog) != nil {
			return errors.New("bootstrap link has an invalid program name")
		}
		socket = filepath.Join(opt.RuntimeDir, "programs", prog, "dial.sock")
	}
	remote := bootstrap.NewClient(socket)
	defer remote.CloseIdleConnections()
	targetPlatform, err := bootstrap.ProbeTarget(ctx, remote, target)
	if err != nil {
		return err
	}
	keys, err := installTrust(opt.StateDir, f.Trust)
	if err != nil {
		return err
	}
	var nodes struct{ Objects []daemon.ObjectView }
	if err := c.call(ctx, http.MethodGet, "/v1/control/objects?kind=Node", nil, &nodes); err != nil { // output:ok reads the answer for its own logic and prints none of it
		return err
	}
	for _, n := range nodes.Objects {
		var spec struct{ Trust struct{ Keys []string } }
		if err := json.Unmarshal(n.Object.Spec, &spec); err != nil {
			return err
		}
		keys = append(keys, spec.Trust.Keys...)
	}
	trust, err := bundle.NewTrust(true, keys...)
	if err != nil {
		return err
	}
	p, err := preset.Load(ctx, f.Preset, targetPlatform, f.SHA256, trust)
	if err != nil {
		return err
	}
	if p.Manifest.Header.Core == "" || p.Manifest.Header.Supervisor == "" {
		return errors.New("target preset must declare core and supervisor artifacts")
	}
	if err := checkBurrowPreset(p.Manifest.Header.Version, version.Version); err != nil {
		return err
	}
	sum, _ := fsutil.SHA256Reader(bytes.NewReader(p.Document))
	if exists && attempt.Digest != sum {
		return errors.New("target preset differs from the original burrow attempt")
	}
	lib, err := filepath.Abs(opt.LibDir)
	if err != nil {
		return err
	}
	paths, err := preset.Resolve(ctx, p.Manifest.Header, targetPlatform, f.Artifacts, "", &artifact.Store{Dir: lib, Mesh: opt.Mesh, State: opt.StateDir}, artifact.Policy{})
	if err != nil {
		return err
	}
	dir, err = os.MkdirTemp(dir, "upload-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	run := bootstrap.Run{Target: target, StdinFile: "invite"}
	sources := make(map[string]bootstrap.Source)
	add := func(name, path string, mode int64) error {
		sum, err := fsutil.SHA256File(path)
		if err != nil {
			return err
		}
		run.Files = append(run.Files, bootstrap.File{Path: name, SHA256: sum, Mode: mode})
		sources[name] = bootstrap.Source{Path: path}
		return nil
	}
	for _, a := range p.Manifest.Header.Artifacts {
		if a.Platform != targetPlatform {
			continue
		}
		name := preset.Binary(a.Name, targetPlatform)
		if err := add(name, paths[a.Name], 0700); err != nil {
			return err
		}
	}
	for name, raw := range map[string][]byte{bundle.ManifestName: p.Document, bundle.SignatureName: p.Signature} {
		file := filepath.Join(dir, name)
		if err := fsutil.WriteAtomic(file, raw, 0600); err != nil {
			return err
		}
		if err := add(name, file, 0600); err != nil {
			return err
		}
	}
	// A link's shared section is the same on every node of a mesh, and nothing
	// carries it to a joiner, so the target gets the sponsor's own Links'
	// shared sections as files, installed like any other --link-shared. The
	// config is per node and never copied.
	linkArgs, err := sponsorLinkShared(ctx, c, p.Manifest, dir, add)
	if err != nil {
		return err
	}
	configArgs, err := targetLinkConfigs(p.Manifest, f.LinkConfigs, dir, add)
	if err != nil {
		return err
	}
	linkArgs = append(linkArgs, configArgs...)
	if !exists {
		token, err := newBurrowToken()
		if err != nil {
			return err
		}
		attempt = burrowAttempt{Mesh: status.Mesh, Inviter: status.Key, Target: target, Via: via, Link: joinLink,
			Name: f.Node, Preset: f.Preset, Digest: sum, Token: token, Unmanaged: f.Unmanaged}
		if err := saveRecord(path, attempt); err != nil {
			return err
		}
	}
	red, err := burrowTicket(ctx, c, attempt.Token, joinLink, f.Node, false)
	if err != nil {
		return err
	}
	if red.Up {
		return completeBurrow(ctx, c, path, &attempt, red.Key)
	}
	if red.Code == "" {
		return errors.New("the burrow invite expired before the target proved membership")
	}
	// The invitation is a file in the tar, then the target command's
	// standard input. No copy sits in either host's staging directory.
	secret := []byte(red.Code)
	secretHash, _ := fsutil.SHA256Reader(bytes.NewReader(secret))
	run.Files = append(run.Files, bootstrap.File{Path: "invite", SHA256: secretHash, Mode: 0600})
	sources["invite"] = bootstrap.Source{Data: secret}
	run.Command = append([]string{preset.Binary(p.Manifest.Header.Core, targetPlatform)}, burrowInstallArgs...)
	run.Command = append(run.Command, "--mesh", opt.Mesh,
		"--preset", "./"+bundle.ManifestName, "--artifacts", ".", "--sha256", sum, "--trust-key", p.Signer.String(), "--join-file", "-")
	run.Command = append(run.Command, linkArgs...)
	if f.Node != "" {
		run.Command = append(run.Command, "--node", f.Node)
	}
	if f.Unmanaged {
		run.Command = append(run.Command, "--unmanaged")
	} else {
		run.Command = append(run.Command, "--grant", status.Key)
	}
	// A target that is installed already does not join again, so it proves
	// its key instead: its warren signs this run's fresh nonce, with the
	// target as named here and this node's key, and the installer prints
	// the signature. The nonce is not secret and lives only in this run.
	nonce, err := burrowproof.NewNonce()
	if err != nil {
		return err
	}
	run.Command = append(run.Command, "--burrow-nonce", nonce, "--burrow-target", burrowproof.EncodeTarget(target),
		"--burrow-inviter", status.Key)
	// A target or link can echo the invite and can forge command output.
	// Success is decided by the key that redeemed this attempt's invite or
	// proved itself for this run, and its locally authenticated peer
	// session. The output is shown for diagnosis with the invite redacted
	// and control characters removed.
	output := newTargetOutput(termErr(), red.Code, attempt.Token)
	err = bootstrap.Send(ctx, remote, run, sources, output)
	output.Flush()
	if err != nil {
		return fmt.Errorf("%w; run the same burrow command again to retry", err)
	}
	proven, err := provenKey(output.proofs, status.Mesh, target, status.Key, nonce)
	if err != nil {
		return err
	}
	return awaitBurrow(ctx, c, path, &attempt, proven)
}

// provenKey checks the proof lines a target printed (at most
// burrowproof.MaxLines were kept) against this run. It returns the key
// that proved itself, or "" if none did. Two keys that both prove
// themselves are refused.
func provenKey(proofs [][2]string, mesh, target, inviter, nonce string) (string, error) {
	proven := ""
	for _, p := range proofs {
		if !burrowproof.Verify(p[0], p[1], mesh, target, inviter, nonce) {
			continue
		}
		if proven != "" && proven != p[0] {
			return "", fmt.Errorf("the target proved two keys, %s and %s; refusing both", proven, p[0])
		}
		proven = p[0]
	}
	return proven, nil
}

// awaitBurrow decides a run once the installer finished. The key is the
// one that redeemed this attempt's invite, else the one that proved itself
// for this run; if both exist they must be the same. Success is that key
// being an active member with an authenticated session (completeBurrow
// checks its management status too), and only then is it recorded.
func awaitBurrow(ctx context.Context, c *client, path string, attempt *burrowAttempt, proven string) error {
	wait, cancel := context.WithTimeout(ctx, burrowWait)
	defer cancel()
	for {
		red, err := burrowTicket(wait, c, attempt.Token, "", "", false)
		if err != nil {
			return err
		}
		if red.Key != "" && proven != "" && red.Key != proven {
			return fmt.Errorf("key %s redeemed this attempt's invite, but the target proved key %s; refusing both", red.Key, proven)
		}
		key := red.Key
		if key == "" {
			key = proven
		}
		if key != "" {
			var now daemon.Status
			if err := c.call(wait, http.MethodGet, "/v1/control/status", nil, &now); err != nil { // output:ok reads the answer for its own logic and prints none of it
				return err
			}
			if peerUp(now, key) {
				return completeBurrow(ctx, c, path, attempt, key)
			}
			if key == proven && peerInactive(now, key) {
				return fmt.Errorf("the target proved key %s, which is not an active member of the mesh; "+
					"a wiped or replaced host needs a new burrow: pass --restart", key)
			}
		}
		select {
		case <-wait.Done():
			if key == "" {
				return errors.New("the target neither redeemed the invite nor proved a key; retry burrow")
			}
			return fmt.Errorf("the target's key %s has not come up as a member over an installed link; retry burrow", key)
		case <-time.After(250 * time.Millisecond):
		}
	}
}

// sponsorLinkShared writes the shared section (`{}` when it has none) of each
// of the sponsor's own Links that the target preset also has into dir, adds
// it to the upload as link-shared-N.json and returns the installer arguments
// that use them. A Link the target's preset lacks cannot take one.
func sponsorLinkShared(ctx context.Context, c *client, m *bundle.Manifest, dir string, add func(name, path string, mode int64) error) ([]string, error) {
	var links struct{ Objects []daemon.ObjectView }
	if err := c.call(ctx, http.MethodGet, "/v1/control/objects?kind=Link", nil, &links); err != nil { // output:ok reads the answer for its own logic and prints none of it
		return nil, err
	}
	have := map[string]bool{}
	for _, o := range m.Objects {
		if o.Kind == object.KindLink {
			have[o.Metadata.Name] = true
		}
	}
	var args []string
	for _, v := range links.Objects {
		name := v.Object.Metadata.Name
		if !have[name] {
			continue
		}
		var spec struct{ Shared json.RawMessage }
		if err := json.Unmarshal(v.Object.Spec, &spec); err != nil {
			return nil, err
		}
		var fields map[string]json.RawMessage
		if len(spec.Shared) == 0 || json.Unmarshal(spec.Shared, &fields) != nil || fields == nil {
			spec.Shared = json.RawMessage("{}")
		}
		if len(spec.Shared) > object.MaxLinkSection {
			return nil, fmt.Errorf("the shared section of Link %q is too large to copy to the target", name)
		}
		file := fmt.Sprintf("link-shared-%d.json", len(args)/2)
		path := filepath.Join(dir, file)
		if err := fsutil.WriteAtomic(path, spec.Shared, 0600); err != nil {
			return nil, err
		}
		if err := add(file, path, 0600); err != nil {
			return nil, err
		}
		args = append(args, "--link-shared", name+"=./"+file)
	}
	return args, nil
}

// targetLinkConfigs writes each --link-config section into dir, adds it to
// the upload as link-config-N.json and returns the installer arguments that
// use them, in the order of the Link names. A Link the target's preset lacks
// is refused here, before anything is sent.
func targetLinkConfigs(m *bundle.Manifest, configs map[string]json.RawMessage, dir string, add func(name, path string, mode int64) error) ([]string, error) {
	have := map[string]bool{}
	for _, o := range m.Objects {
		if o.Kind == object.KindLink {
			have[o.Metadata.Name] = true
		}
	}
	names := make([]string, 0, len(configs))
	for name := range configs {
		if !have[name] {
			return nil, fmt.Errorf("--link-config names Link %q, which the target's preset does not have", name)
		}
		names = append(names, name)
	}
	slices.Sort(names)
	var args []string
	for i, name := range names {
		file := fmt.Sprintf("link-config-%d.json", i)
		path := filepath.Join(dir, file)
		if err := fsutil.WriteAtomic(path, configs[name], 0600); err != nil {
			return nil, err
		}
		if err := add(file, path, 0600); err != nil {
			return nil, err
		}
		args = append(args, "--link-config", name+"=./"+file)
	}
	return args, nil
}

// checkBurrowPreset refuses a preset older than the burrowing warren. The
// target's installer compares the preset with the core it was sent, which
// always matches, so only the sponsor can tell that an old, still trusted
// signed preset is being replayed.
func checkBurrowPreset(presetVersion, running string) error {
	if err := bundle.CheckCoreVersion(presetVersion, running); err != nil {
		return fmt.Errorf("target preset core %s is older than this warren %s: %w", presetVersion, running, err)
	}
	return nil
}

func peerUp(status daemon.Status, key string) bool {
	for _, p := range status.Peers {
		if p.Key == key && p.Active && p.Up {
			return true
		}
	}
	return false
}

// peerInactive: key is known to the mesh and is not an active member (it
// left or was revoked).
func peerInactive(status daemon.Status, key string) bool {
	for _, p := range status.Peers {
		if p.Key == key {
			return !p.Active
		}
	}
	return false
}

// resumeBurrow picks up a recorded attempt. done: the target is a confirmed
// member and nothing is left to do. Otherwise the record may carry a new
// invite and the caller runs the installer again.
//
// A completed attempt never starts over by itself: success is the recorded
// key being an active member with a session (it proved itself once), and
// anything else is refused with the state named. Only --restart issues a
// new invite to a host that was already burrowed. An attempt that never
// completed succeeds here only through its invite's key; otherwise the
// installer runs again and the target can prove its key.
func resumeBurrow(ctx context.Context, c *client, status daemon.Status, path string, attempt *burrowAttempt) (done bool, err error) {
	if attempt.Key != "" {
		if err := clearBurrowToken(ctx, c, path, attempt); err != nil {
			return false, err
		}
		for _, p := range status.Peers {
			if p.Key == attempt.Key && p.Active {
				return true, settleBurrow(ctx, c, attempt.Key, attempt.Unmanaged)
			}
		}
		return false, fmt.Errorf("the target's key %s is not an active member of the mesh (it left, was revoked or never joined); "+
			"a wiped or replaced host needs a new burrow: pass --restart to start a fresh attempt", attempt.Key)
	}
	red, err := burrowTicket(ctx, c, attempt.Token, "", "", false)
	if err != nil {
		return false, err
	}
	if red.Up {
		return true, completeBurrow(ctx, c, path, attempt, red.Key)
	}
	if red.Sponsored && !red.Active {
		return false, fmt.Errorf("this attempt's invite is spent, but its key %s is not an active member; "+
			"pass --restart to start a fresh attempt", red.Key)
	}
	if !red.Found || (red.Expired && !red.Active) {
		// The old invite expired, or was never issued, and its key (if any)
		// was never admitted, so it cannot finish this attempt. Release it
		// and start over with a fresh one-hour invite. An invite still in time,
		// or whose key is a member, is kept so that key can re-run its
		// installer.
		if red.Found {
			if _, err := burrowTicket(ctx, c, attempt.Token, "", "", true); err != nil {
				return false, err
			}
		}
		if attempt.Token, err = newBurrowToken(); err != nil {
			return false, err
		}
		if err := saveRecord(path, *attempt); err != nil {
			return false, err
		}
	}
	return false, nil
}

// releaseBurrow gives up an attempt's invite. The record stays until a new
// attempt overwrites it, so a crash in between loses nothing.
func releaseBurrow(ctx context.Context, c *client, a burrowAttempt) error {
	if a.Token == "" {
		return nil
	}
	_, err := burrowTicket(ctx, c, a.Token, "", "", true)
	return err
}

func newBurrowToken() (string, error) {
	var token [32]byte
	if _, err := rand.Read(token[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(token[:]), nil
}

// targetOutput writes a target's bootstrap output line by line, with every
// secret replaced and anything but printable text and tabs dropped, so a
// target cannot drive the operator's terminal or put the invite into a log.
type targetOutput struct {
	w       io.Writer
	secrets []string
	buf     []byte
	// proofs are the first burrowproof.MaxLines well-formed proof lines,
	// as key and signature, read from cleaned and redacted whole lines.
	proofs [][2]string
}

const maxOutputLine = 64 << 10

func newTargetOutput(w io.Writer, secrets ...string) *targetOutput {
	t := &targetOutput{w: w}
	for _, s := range secrets {
		if s != "" {
			t.secrets = append(t.secrets, s)
		}
	}
	return t
}

func (t *targetOutput) Write(p []byte) (int, error) {
	t.buf = append(t.buf, p...)
	for {
		i := bytes.IndexByte(t.buf, '\n')
		if i < 0 {
			break
		}
		t.line(t.buf[:i])
		t.buf = t.buf[i+1:]
	}
	if len(t.buf) > maxOutputLine {
		t.cut()
	}
	return len(p), nil
}

// cut writes out most of an over-long unterminated line. The buffer is
// cleaned and redacted whole first, and what stays behind is any trailing
// piece that could be the start of a secret (or of a character), so a
// secret is never printed across two lines.
func (t *targetOutput) cut() {
	raw := t.buf
	// An incomplete character at the end waits for its remaining bytes.
	end := len(raw)
	for back := 1; back < utf8.UTFMax && back <= len(raw); back++ {
		if r, _ := utf8.DecodeRune(raw[len(raw)-back:]); r == utf8.RuneError && !utf8.FullRune(raw[len(raw)-back:]) {
			end = len(raw) - back
			break
		}
	}
	head, tail := t.clean(string(raw[:end])), string(raw[end:])
	// head is clean text now; hold back the longest suffix that begins a
	// secret.
	hold := 0
	for _, secret := range t.secrets {
		for n := min(len(secret)-1, len(head)); n > hold; n-- {
			if strings.HasSuffix(head, secret[:n]) {
				hold = n
				break
			}
		}
	}
	t.write(head[:len(head)-hold])
	t.buf = append([]byte(head[len(head)-hold:]), tail...)
}

// Flush writes a final line without a newline.
func (t *targetOutput) Flush() {
	if len(t.buf) > 0 {
		t.line(t.buf)
		t.buf = nil
	}
}

// clean drops everything but printable text and tabs, then replaces every
// secret. Cleaning comes first: a secret with control or format characters
// inside it is only a secret once they are gone.
func (t *targetOutput) clean(s string) string {
	s = strings.Map(func(r rune) rune {
		if r == '\t' || printable(r) {
			return r
		}
		return -1
	}, s)
	for _, secret := range t.secrets {
		s = strings.ReplaceAll(s, secret, "[redacted]")
	}
	return s
}

func printable(r rune) bool { return termsafe.Printable(r) }

// sanitizedWriter passes text from a remote host to a terminal: newlines
// and tabs stay, every other control, format or invalid byte is dropped.
type sanitizedWriter struct {
	w     io.Writer
	carry []byte // the start of a character that continues in the next write
}

func newSanitizedWriter(w io.Writer) *sanitizedWriter { return &sanitizedWriter{w: w} }

func (s *sanitizedWriter) Write(p []byte) (int, error) {
	b := append(s.carry, p...)
	s.carry = nil
	end := len(b)
	for back := 1; back < utf8.UTFMax && back <= len(b); back++ {
		if !utf8.FullRune(b[len(b)-back:]) {
			end = len(b) - back
			break
		}
	}
	s.carry = append([]byte(nil), b[end:]...)
	_, err := io.WriteString(s.w, termsafe.Clean(string(b[:end])))
	return len(p), err
}

// Flush drops a character that never finished.
func (s *sanitizedWriter) Flush() error { s.carry = nil; return nil }

func (t *targetOutput) write(s string) { _, _ = fmt.Fprintf(t.w, "target: %s\n", s) }

func (t *targetOutput) line(raw []byte) {
	s := t.clean(string(raw))
	if key, sig, ok := burrowproof.ParseLine(s); ok && len(t.proofs) < burrowproof.MaxLines {
		t.proofs = append(t.proofs, [2]string{key, sig})
	}
	t.write(s)
}

func bootstrapLink(status daemon.Status, via string) (string, error) {
	if filepath.IsAbs(via) {
		return via, nil
	}
	if via != "" {
		if l, ok := status.Links[via]; ok && l.Up && slices.Contains(l.Capabilities, bootstrap.Capability) {
			return via, nil
		}
		return "", errors.New("--via must name a connected bootstrap-capable link or an absolute plugin path")
	}
	var found string
	for id, l := range status.Links {
		if !l.Up || !slices.Contains(l.Capabilities, bootstrap.Capability) {
			continue
		}
		if found != "" {
			return "", errors.New("several bootstrap links are connected; pass --via")
		}
		found = id
	}
	if found == "" {
		return "", errors.New("no bootstrap-capable link is connected; pass --via or install the target locally")
	}
	return found, nil
}

func inviteLink(status daemon.Status, link, via string) (string, error) {
	if link != "" {
		if l, ok := status.Links[link]; ok && l.Up && l.Address != "" {
			return link, nil
		}
		return "", errors.New("--link must name a connected link advertising a reachable address")
	}
	if l, ok := status.Links[via]; ok && l.Up && l.Address != "" {
		return via, nil
	}
	for id, l := range status.Links {
		if !l.Up || l.Address == "" {
			continue
		}
		if link != "" {
			return "", errors.New("several links can advertise the sponsor; pass --link")
		}
		link = id
	}
	if link == "" {
		return "", errors.New("no installed link advertises a sponsor address")
	}
	return link, nil
}

// temporaryLink supplies the same link contract to an operator-selected
// executable in a private directory. It cannot reach the node's peer
// listener through this socket and its routes are discarded.
func temporaryLink(ctx context.Context, runtime, exe, configFile string) (string, func(), error) {
	var config json.RawMessage
	if configFile != "" {
		parsed, err := parseLinkSections("--via-config", []string{"bootstrap=" + configFile})
		if err != nil {
			return "", nil, err
		}
		config = parsed["bootstrap"]
	}
	dir, err := os.MkdirTemp(runtime, "boot-")
	if err != nil {
		return "", nil, err
	}
	ln, err := fsutil.ListenUnix(filepath.Join(dir, "link.sock"))
	if err != nil {
		os.RemoveAll(dir)
		return "", nil, err
	}
	socket := filepath.Join(dir, "dial.sock")
	srv := linkapi.New("bootstrap", socket, linkapi.Handlers{}, config, json.RawMessage("{}"))
	child, cancel := context.WithCancel(ctx)
	go func() { _ = srv.Serve(child, ln) }()
	cmd := exec.CommandContext(child, exe)
	cmd.Env = append(os.Environ(), "WARREN_PROGRAM_DIR="+dir)
	if err := cmd.Start(); err != nil {
		cancel()
		_ = ln.Close()
		_ = os.RemoveAll(dir)
		return "", nil, err
	}
	done := make(chan struct{})
	go func() { _ = cmd.Wait(); close(done) }()
	closeLink := func() { cancel(); _ = srv.Close(); <-done; _ = os.RemoveAll(dir) }
	timeout := time.NewTimer(10 * time.Second)
	defer timeout.Stop()
	for {
		if slices.Contains(srv.Capabilities(), bootstrap.Capability) {
			return socket, closeLink, nil
		}
		select {
		case <-ctx.Done():
			closeLink()
			return "", nil, ctx.Err()
		case <-done:
			closeLink()
			return "", nil, errors.New("temporary link stopped before handshake")
		case <-timeout.C:
			closeLink()
			return "", nil, errors.New("temporary link did not advertise bootstrap")
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func burrowTicket(ctx context.Context, c *client, token, link, node string, finish bool) (redemption, error) {
	var red redemption
	err := c.call(ctx, http.MethodPost, "/v1/control/burrow-invite", map[string]any{"token": token, "link": link, "node": node, "finish": finish}, &red) // output:ok reads the answer for its own logic and prints none of it
	return red, err
}

func completeBurrow(ctx context.Context, c *client, path string, a *burrowAttempt, key string) error {
	if err := settleBurrow(ctx, c, key, a.Unmanaged); err != nil {
		return err
	}
	a.Key = key
	if err := saveRecord(path, a); err != nil {
		return err
	}
	return clearBurrowToken(ctx, c, path, a)
}

func clearBurrowToken(ctx context.Context, c *client, path string, a *burrowAttempt) error {
	if a.Token == "" {
		return nil
	}
	if _, err := burrowTicket(ctx, c, a.Token, "", "", true); err != nil {
		return err
	}
	a.Token = ""
	return saveRecord(path, a)
}

// burrowSettle bounds how long burrow waits, once the target's session is
// up, for the rest of what it reports to reach this node: the target's
// endorsed name and its committed install.
const burrowSettle = 30 * time.Second

// errBurrowSettling marks a target whose session is up but whose name or
// committed install has not reached this node yet: worth waiting for.
var errBurrowSettling = errors.New("burrow target still settling")

// settleBurrow reads this node's status until confirmBurrow accepts the
// target or burrowSettle passes. The target's session can come up before its
// name or its install's commit has reached this node, so a single read may
// see a member it cannot yet name. Any other failure, such as the target
// being offline, is reported at once.
func settleBurrow(ctx context.Context, c *client, key string, unmanaged bool) error {
	wait, cancel := context.WithTimeout(ctx, burrowSettle)
	defer cancel()
	var last error
	for {
		var status daemon.Status
		if err := c.call(wait, http.MethodGet, "/v1/control/status", nil, &status); err != nil { // output:ok the status goes to confirmBurrow, which prints the peer's name through termOut, cleaned
			return settleFailure(ctx, wait, err, last)
		}
		err := confirmBurrow(wait, c, status, key, unmanaged)
		if err == nil {
			return nil
		}
		if !errors.Is(err, errBurrowSettling) {
			return settleFailure(ctx, wait, err, last)
		}
		last = err
		select {
		case <-wait.Done():
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return last
		case <-time.After(250 * time.Millisecond):
		}
	}
}

// settleFailure picks what settleBurrow reports for err: a cancelled
// command as such, and when the settle deadline cut a call short, the last
// reason the target was still settling rather than a bare deadline error.
func settleFailure(ctx, wait context.Context, err, last error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if wait.Err() != nil && last != nil {
		return last
	}
	return err
}

func confirmBurrow(ctx context.Context, c *client, status daemon.Status, key string, unmanaged bool) error {
	for _, p := range status.Peers {
		if p.Key != key || !p.Active || !p.Up {
			continue
		}
		if p.Name == "" {
			return fmt.Errorf("target joined, but its name has not reached this node yet: %w", errBurrowSettling)
		}
		if !unmanaged {
			var remote daemon.Status
			if err := c.call(ctx, http.MethodGet, "/v1/control/manage/status?node="+url.QueryEscape(key), nil, &remote); err != nil { // output:ok reads the answer for its own logic and prints none of it
				// The target answers not granted until it commits the policy
				// that carries the grant, which its daemon retries: wait for it.
				return fmt.Errorf("target joined, but its management grant is unavailable: %w (%w)", err, errBurrowSettling)
			}
			if remote.Key != key || remote.Mesh != status.Mesh || remote.Staged != 0 {
				return fmt.Errorf("target has not finished committing its install: %w", errBurrowSettling)
			}
		}
		outf("burrowed %s (%s)\n", p.Name, key)
		return nil
	}
	return errors.New("the target's authenticated peer session is offline")
}
