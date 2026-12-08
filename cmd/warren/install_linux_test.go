package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/bundle"
	"github.com/warren-mesh/warren-mesh/internal/daemon"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/preset"
	"github.com/warren-mesh/warren-mesh/internal/testbin"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testproc"
	"github.com/warren-mesh/warren-mesh/sdk/go/version"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// burrowRig is two test hosts, a and b, with an exec supervisor each and a
// fake SSH that runs b's side of a burrow locally. Presets give each node's
// TCP link its own loopback port.
type burrowRig struct {
	ctx              context.Context
	root, bins, a, b string
	warrenExe        string
	key              bundle.TrustKey
	first, second    string // a's preset (by name) and b's preset file
	runtimeBase      func(dir string) string
	env              func(dir string) []string
}

func newBurrowRig(t *testing.T) *burrowRig {
	t.Helper()
	// Keep socket paths bounded and put all state, homes, units and ssh
	// fixtures under a single private test root.
	// Their cleanups run last and kill every process started under them:
	// the exec supervisor leaves its programs running when it stops. A run
	// that was killed is cleaned up by the next one.
	root := testproc.Dir(t, "", "wi-")
	// The long GOTMPDIR stays on disk. A short alias keeps only the
	// kernel's socket path strings within the Unix socket limit.
	short := testproc.Dir(t, "", "wi-")
	alias := filepath.Join(short, "r")
	if err := os.Symlink(root, alias); err != nil {
		t.Fatal(err)
	}
	runtimeBase := func(dir string) string { return filepath.Join(alias, filepath.Base(dir), "r") }
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	t.Cleanup(cancel)

	bins := filepath.Join(root, "bin")
	if err := os.Mkdir(bins, 0700); err != nil {
		t.Fatal(err)
	}
	testbin.Build(t, ctx, bins, "warren", "warren-exec", "warren-link-ssh", "warren-link-tcp", "warren-link-wireguard-netstack", "warren-tailscale", "warren-update")
	putTestFile(t, filepath.Join(bins, "systemctl"), "#!/bin/sh\nexit 0\n", 0700)
	putTestFile(t, filepath.Join(bins, "ssh"), fakeSSH, 0700)
	putTestFile(t, filepath.Join(bins, "scp"), fakeSCP, 0700)
	warrenExe := filepath.Join(bins, "warren")
	a, b := filepath.Join(root, "a"), filepath.Join(root, "b")
	for _, dir := range []string{a, b} {
		if err := os.MkdirAll(filepath.Join(dir, "r"), 0700); err != nil {
			t.Fatal(err)
		}
	}
	pub, private, err := bundle.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	key, err := bundle.ParseTrustKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	arch := runtime.GOOS + "/" + runtime.GOARCH
	if err := os.Mkdir(filepath.Join(root, "presets"), 0700); err != nil {
		t.Fatal(err)
	}
	buildPreset := func(name string, port int) string {
		t.Helper()
		raw, err := preset.Build("linux-exec", arch, version.Release, bins)
		if err != nil {
			t.Fatal(err)
		}
		// The preset's TCP plugin on each test node listens on a distinct
		// loopback port. The template's other defaults are used as shipped.
		doc := string(raw)
		m, err := bundle.ParseManifest(map[string][]byte{bundle.ManifestName: raw})
		if err != nil {
			t.Fatal(err)
		}
		for _, o := range m.Objects {
			if o.Kind != object.KindProgram || o.Metadata.Name != "tcp" {
				continue
			}
			var spec struct{ Artifact string }
			if err := json.Unmarshal(o.Spec, &spec); err != nil {
				t.Fatal(err)
			}
			line := "  artifact: " + spec.Artifact
			doc = strings.Replace(doc, line, fmt.Sprintf("  args: [--listen, '127.0.0.1:%d']\n%s", port, line), 1)
		}
		if doc == string(raw) {
			t.Fatal("did not set test preset's port")
		}
		path := filepath.Join(root, "presets", name)
		putTestFile(t, path, doc, 0600)
		sig, err := bundle.Sign(private, []byte(doc), "throwaway test key")
		if err != nil {
			t.Fatal(err)
		}
		putTestFile(t, path+".minisig", string(sig), 0600)
		return path
	}
	first := buildPreset(preset.Filename("linux-exec", arch), freePort(t))
	second := buildPreset("target.yaml", freePort(t))
	path := bins + string(os.PathListSeparator) + os.Getenv("PATH")
	env := func(dir string) []string {
		return scratchEnv(dir, "PATH="+path, "TMPDIR="+dir, "XDG_CONFIG_HOME="+filepath.Join(dir, "c"),
			"WARREN_STATE_DIR="+filepath.Join(dir, "s"), "WARREN_RUNTIME_DIR="+runtimeBase(dir),
			"WARREN_LIB_DIR="+filepath.Join(dir, "l"), "WARREN_MESH=inst", "WARREN_PRESET_DIR="+filepath.Dir(first),
			"TARGET_HOME="+b, "TARGET_RUNTIME="+runtimeBase(b), "SSH_TRACE="+filepath.Join(root, "ssh-argv"))
	}
	for _, dir := range []string{a, b} {
		startSupervisor(t, dir, env(dir))
	}
	return &burrowRig{ctx: ctx, root: root, bins: bins, a: a, b: b, warrenExe: warrenExe, key: key,
		first: first, second: second, runtimeBase: runtimeBase, env: env}
}

func (r *burrowRig) run(dir string, args ...string) (string, error) {
	cmd := exec.CommandContext(r.ctx, r.warrenExe, args...)
	cmd.Env = r.env(dir)
	raw, err := cmd.CombinedOutput()
	return string(raw), err
}

func (r *burrowRig) ok(t *testing.T, dir string, args ...string) string {
	t.Helper()
	raw, err := r.run(dir, args...)
	if err != nil {
		t.Fatalf("%v: %v\n%s", args, err, raw)
	}
	return raw
}

func TestInstallAndBurrowAfterLostReply(t *testing.T) {
	r := newBurrowRig(t)
	ctx, root, bins, a, b, warrenExe, key, second, runtimeBase := r.ctx, r.root, r.bins, r.a, r.b, r.warrenExe, r.key, r.second, r.runtimeBase
	env := r.env
	run := r.run
	ok := func(dir string, args ...string) string {
		t.Helper()
		return r.ok(t, dir, args...)
	}
	if out, err := run(a, "node", "install", "--preset", "linux-exec", "--artifacts", bins, "--node", "alpha"); err == nil ||
		!strings.Contains(out, "signature by no trusted key") {
		t.Fatalf("unsigned trust path accepted: %v %s", err, out)
	}
	// The sponsor's tcp Link has a shared section that is not the preset's;
	// burrow must give the target the same one, but not the sponsor's
	// per-node config. Keys the link does not read keep the two nodes'
	// listeners apart.
	sharedFile := filepath.Join(root, "tcp-shared.yaml")
	putTestFile(t, sharedFile, "marker: from-the-sponsor\nlist: [1, 2]\n", 0600)
	// Burrow sends every Link the target preset has, `{}` where the sponsor's
	// shared section is empty.
	emptyFile := filepath.Join(root, "empty.json")
	putTestFile(t, emptyFile, "{}", 0600)
	configFile := filepath.Join(root, "tcp-config.yaml")
	putTestFile(t, configFile, "pernode: sponsor-only-value\n", 0600)
	ok(a, "node", "install", "--preset", "linux-exec", "--artifacts", bins, "--trust-key", key.String(), "--node", "alpha",
		"--link-shared", "tcp="+sharedFile, "--link-config", "tcp="+configFile)
	var alpha daemon.Status
	if err := json.Unmarshal([]byte(ok(a, "status", "-o", "json")), &alpha); err != nil {
		t.Fatal(err)
	}
	if alpha.Node != "alpha" || alpha.Mesh == "" || alpha.Supervisor != "exec" {
		t.Fatalf("unexpected genesis: %+v", alpha)
	}
	if raw := ok(a, "get", "NodePolicy", "-o", "json"); !strings.Contains(raw, `"accept": []`) {
		t.Fatalf("genesis policy: %s", raw)
	}

	testwait.For(t, "alpha's tcp and ssh links up", func() bool {
		raw, err := run(a, "status", "-o", "json")
		var s daemon.Status
		return err == nil && json.Unmarshal([]byte(raw), &s) == nil && s.Links["tcp"].Up && s.Links["ssh"].Up
	})
	args := []string{"node", "burrow", "test@target.invalid", "--via", filepath.Join(bins, "warren-link-ssh"),
		"--preset", second, "--artifacts", bins, "--trust-key", key.String(), "--node", "beta"}
	if out, err := run(a, append(args, "--link-shared", "tcp="+sharedFile)...); err == nil || !strings.Contains(out, "burrow takes no --link-shared") {
		t.Fatalf("burrow with --link-shared: %v %s", err, out)
	}
	// A --link-config for a Link the target's preset lacks is refused before
	// anything is sent.
	if out, err := run(a, append(args, "--link-config", "nosuch="+sharedFile)...); err == nil || !strings.Contains(out, `names Link "nosuch", which the target's preset does not have`) {
		t.Fatalf("burrow with an unknown --link-config: %v %s", err, out)
	}
	out, err := run(a, args...)
	if err == nil || !strings.Contains(out, "bootstrap run reply was lost") || strings.Contains(out, "wrn1.") {
		t.Fatalf("expected a safe lost reply: %v %s", err, out)
	}
	// The remote install finished and lost its reply. Run it again against
	// the exact private state with the same invite on stdin, then retry from
	// the original CLI. Neither execution should make another identity.
	betaKeyPath := filepath.Join(b, "s", "inst", "node.key")
	betaKey, err := os.ReadFile(betaKeyPath)
	if err != nil {
		t.Fatal(err)
	}
	var beta daemon.Status
	if err := json.Unmarshal([]byte(ok(b, "status", "-o", "json")), &beta); err != nil {
		t.Fatal(err)
	}
	if beta.Node != "beta" || beta.Mesh != alpha.Mesh || beta.Staged != 0 {
		t.Fatalf("unexpected joined target: %+v", beta)
	}
	// The burrowed target ran warren from a staging directory that is gone
	// now; the install left it a warren command.
	if out, err := versionCmd(b).CombinedOutput(); err != nil {
		t.Fatalf("the target's warren command: %v %s", err, out)
	}
	testwait.For(t, "alpha to list beta's key in beta's status", func() bool {
		raw, err := run(a, "status", "--node", "beta", "-o", "json")
		return err == nil && strings.Contains(raw, beta.Key)
	})
	attemptDir := filepath.Join(a, "s", "inst", "burrow")
	records, err := filepath.Glob(filepath.Join(attemptDir, "*.json"))
	if err != nil || len(records) != 1 {
		t.Fatal("missing durable burrow attempt")
	}
	attempt, exists, err := loadRecord[burrowAttempt](records[0])
	if err != nil || !exists || attempt.Token == "" {
		t.Fatal("missing invite token")
	}
	ctl := &client{sock: filepath.Join(runtimeBase(a), "inst", "control.sock")}
	ticket, err := burrowTicket(ctx, ctl, attempt.Token, "tcp", "beta", false)
	if err != nil || ticket.Code == "" || ticket.Key != beta.Key {
		t.Fatal("wrong invite redemption")
	}
	retry := exec.CommandContext(ctx, warrenExe, "node", "install", "--preset", second, "--artifacts", bins, "--trust-key", key.String(),
		"--node", "beta", "--grant", alpha.Key, "--join-file", "-", "--link-shared", "tcp="+sharedFile,
		"--link-shared", "ssh="+emptyFile, "--link-shared", "ts="+emptyFile, "--link-shared", "wireguard-netstack="+emptyFile)
	retry.Env, retry.Stdin = env(b), strings.NewReader(ticket.Code)
	if out, err := retry.CombinedOutput(); err != nil || !strings.Contains(string(out), beta.Key) || strings.Contains(string(out), "wrn1.") {
		t.Fatalf("rerun the target installer: %v %s", err, out)
	}
	// The attempt never completed, and its key redeemed the invite and is
	// up. --restart issues a fresh invite that the installed target never
	// redeems: the target proves its key for this run instead, and that key
	// is recorded.
	restart := append(append([]string(nil), args...), "--restart")
	proved := func(raw string) bool {
		return strings.Contains(raw, "target: warren-burrow-proof "+beta.Key+" ") && strings.Contains(raw, "burrowed beta ("+beta.Key+")")
	}
	recorded := func() string {
		rec, _, err := loadRecord[burrowAttempt](records[0])
		if err != nil {
			t.Fatal(err)
		}
		return rec.Key
	}
	if raw := ok(a, restart...); !proved(raw) || strings.Contains(raw, "wrn1.") || recorded() != beta.Key {
		t.Fatalf("restart of a never-completed attempt: %s", raw)
	}
	if raw := ok(a, args...); !strings.Contains(raw, beta.Key) {
		t.Fatalf("completed retry: %s", raw)
	}
	// --restart on a live, installed target with a completed attempt: the
	// proof decides again. A plain retry after it re-confirms the record.
	if raw := ok(a, restart...); !proved(raw) || strings.Contains(raw, "wrn1.") || recorded() != beta.Key {
		t.Fatalf("restart on a live target: %s", raw)
	}
	if raw := ok(a, args...); !strings.Contains(raw, beta.Key) {
		t.Fatalf("retry after restart: %s", raw)
	}

	for _, dir := range []string{a, b} {
		if raw := ok(dir, "get", "Link", "tcp", "-o", "json"); !strings.Contains(raw, "from-the-sponsor") {
			t.Fatalf("the Link's shared section is not the sponsor's on %s: %s", filepath.Base(dir), raw)
		}
	}
	if raw := ok(a, "get", "Link", "tcp", "-o", "json"); !strings.Contains(raw, "sponsor-only-value") {
		t.Fatalf("the sponsor lost its own config: %s", raw)
	}
	if raw := ok(b, "get", "Link", "tcp", "-o", "json"); strings.Contains(raw, "sponsor-only-value") || strings.Contains(raw, "pernode") {
		t.Fatalf("the sponsor's per-node config was copied to the target: %s", raw)
	}
	if raw := ok(b, "status", "-o", "json"); strings.Contains(raw, `"note"`) {
		t.Fatalf("the target carries the sponsor's shared section but is warned: %s", raw)
	}
	policy := ok(b, "get", "NodePolicy", "-o", "json")
	if !strings.Contains(policy, `"name": "admin"`) || !strings.Contains(policy, alpha.Key) || !strings.Contains(policy, `"*"`) {
		t.Fatalf("missing admin policy: %s", policy)
	}
	changed := filepath.Join(root, "node.yaml")
	putTestFile(t, changed, "kind: Node\nmetadata: {name: node}\nspec: {labels: {tested: yes}}\n", 0600)
	if raw := ok(a, "apply", "--node", "beta", "-f", changed); !strings.Contains(raw, "committed") {
		t.Fatalf("signed remote apply: %s", raw)
	}
	if raw := ok(a, "logs", "--node", "beta", "--tail", "50"); strings.TrimSpace(raw) == "" {
		t.Fatal("remote logs are empty")
	}
	// alpha's genesis policy accepts nothing remote: beta may not read it.
	if raw, err := run(b, "logs", "--node", "alpha", "--tail", "5"); err == nil {
		t.Fatalf("remote logs without a grant: %s", raw)
	}
	if raw, err := run(b, "status", "--node", "alpha"); err == nil {
		t.Fatalf("remote status without a grant: %s", raw)
	}
	var members struct{ Members []struct{ Key string } }
	if raw := ok(a, "members", "-o", "json"); json.Unmarshal([]byte(raw), &members) != nil || len(members.Members) != 2 {
		t.Fatalf("expected exactly two members: %s", raw)
	}
	same, err := os.ReadFile(betaKeyPath)
	if err != nil || string(same) != string(betaKey) {
		t.Fatal("retry changed the target's private key")
	}
	trace, err := os.ReadFile(filepath.Join(root, "ssh-argv"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(trace), "wrn1.") || !strings.Contains(string(trace), "StrictHostKeyChecking=yes") ||
		!strings.Contains(string(trace), "BatchMode=yes") || !strings.Contains(string(trace), "ForwardAgent=no") {
		t.Fatal("unexpected SSH invocation or leaked invite")
	}
	entries, err := os.ReadDir(filepath.Join(a, "s", "inst", "burrow"))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		rec, ok, err := loadRecord[burrowAttempt](filepath.Join(a, "s", "inst", "burrow", e.Name()))
		if !ok || err != nil || rec.Token != "" || rec.Key != beta.Key {
			t.Fatal("attempt did not clear its invitation")
		}
	}
}

func startSupervisor(t *testing.T, root string, env []string) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan *exec.Cmd, 1)
	ended := make(chan error, 1)
	state := filepath.Join(root, "s", "inst")
	go func() {
		tick := time.NewTicker(20 * time.Millisecond)
		defer tick.Stop()
		for {
			s, err := supervisor.ReadSeed(supervisor.SeedPath(state))
			if err == nil {
				cmd := exec.Command(s.Supervisor.Path, "run", "--mesh", "inst", "--seed", supervisor.SeedPath(state))
				testproc.Attach(cmd)
				cmd.Env = env
				log, err := os.Create(filepath.Join(root, "supervisor.log"))
				if err != nil {
					ended <- err
					return
				}
				defer log.Close()
				cmd.Stdout, cmd.Stderr = log, log
				if err := cmd.Start(); err != nil {
					ended <- err
					return
				}
				started <- cmd
				ended <- cmd.Wait()
				return
			}
			select {
			case <-ctx.Done():
				ended <- nil
				return
			case <-tick.C:
			}
		}
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case cmd := <-started:
			s, err := supervisor.ReadSeed(supervisor.SeedPath(state))
			if err == nil {
				c := supervisor.NewClient(filepath.Join(s.RuntimeDir, "lifecycle.sock"))
				c.Token = s.Token
				defer c.Close()
				stop, done := context.WithTimeout(context.Background(), 4*time.Second)
				_ = c.Do(stop, http.MethodPost, "stop", nil, nil)
				done()
			}
			_ = cmd.Process.Signal(syscall.SIGTERM)
			grace := time.NewTimer(testwait.Timeout()) // testwait:ok safety-net timeout, scaled
			defer grace.Stop()
			select {
			case <-ended:
			case <-grace.C:
				_ = cmd.Process.Kill()
				<-ended
				t.Error("test supervisor did not stop")
			}
		case err := <-ended:
			if err != nil {
				t.Errorf("test supervisor: %v", err)
			}
		}
	})
}

var (
	freePortMu   sync.Mutex
	freePortUsed = map[int]bool{}
)

// freePort returns a port nothing listens on. It stays below the kernel's
// ephemeral range, so a bind to port 0 or an outgoing connect elsewhere (other
// packages' tests run in parallel) is never handed it, and it never returns
// the same port twice in one process.
func freePort(t *testing.T) int {
	t.Helper()
	lo, hi := 20000, 32767
	if raw, err := os.ReadFile("/proc/sys/net/ipv4/ip_local_port_range"); err == nil {
		var a, b int
		if n, _ := fmt.Sscan(string(raw), &a, &b); n == 2 && a > 1024 {
			hi = a - 1
		}
	}
	if hi-lo < 100 {
		lo = 1100
	}
	if hi-lo < 100 {
		t.Fatalf("no port range below the ephemeral range (up to %d)", hi)
	}
	freePortMu.Lock()
	defer freePortMu.Unlock()
	for range 200 {
		port := lo + rand.IntN(hi-lo+1)
		if freePortUsed[port] {
			continue
		}
		ln, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
		if err != nil {
			continue
		}
		ln.Close()
		freePortUsed[port] = true
		return port
	}
	t.Fatal("no free port found")
	return 0
}

func putTestFile(t *testing.T, path, data string, mode os.FileMode) {
	t.Helper()
	if err := os.WriteFile(path, []byte(data), mode); err != nil {
		t.Fatal(err)
	}
}

const fakeSSH = `#!/bin/sh
set -eu
printf '%s\n' "$@" >> "$SSH_TRACE"
case " $* " in
 *" -F none "*" BatchMode=yes "*" StrictHostKeyChecking=yes "*" ForwardAgent=no "*) ;;
 *) exit 29;;
esac
for arg do command=$arg; done
cd "$TARGET_HOME"
export HOME="$TARGET_HOME" XDG_CONFIG_HOME="$TARGET_HOME/c"
export WARREN_STATE_DIR="$TARGET_HOME/s" WARREN_RUNTIME_DIR="$TARGET_RUNTIME" WARREN_LIB_DIR="$TARGET_HOME/l"
case "$command" in
 *"'./warren'"*)
  # An untrusted target may echo its stdin, the invite, back.
  code=$(cat)
  printf '%s\n' "$code" | sh -c "$command"
  printf 'echo %s\n' "$code"
  if [ ! -e reply-dropped ]; then
   touch reply-dropped
   # Only the temporary link process that this fake SSH invocation belongs to.
   kill -TERM "$PPID"
  fi
  ;;
 *) exec sh -c "$command";;
esac
`

const fakeSCP = `#!/bin/sh
set -eu
printf '%s\n' "$@" >> "$SSH_TRACE"
while [ "$1" != -- ]; do shift; done
shift
for arg do dest=$arg; done
dest=${dest#*:}
while [ "$#" -gt 1 ]; do
 case "$1" in
  ./invite) exit 28;;
  ./*) cp -p "$1" "$TARGET_HOME/$dest";;
  *) exit 29;;
 esac
 shift
done
`

// versionCmd is the target's own warren command, run as `warren version`
// under scratch directories.
func versionCmd(home string) *exec.Cmd {
	cmd := exec.Command(filepath.Join(home, ".local", "bin", "warren"), "version")
	cmd.Env = scratchEnv(home)
	return cmd
}
