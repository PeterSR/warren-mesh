//go:build unix

package daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/sdk/go/client"
	"github.com/warren-mesh/warren-mesh/sdk/go/selector"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// syncBuffer collects log lines from several goroutines.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) Contains(s string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return bytes.Contains(b.buf.Bytes(), []byte(s))
}

func captureLogs(t *testing.T) *syncBuffer {
	b := &syncBuffer{}
	logCapture = b
	t.Cleanup(func() { logCapture = nil })
	return b
}

// secretFiles reads secrets/<secret>/<value> in every instance directory of
// a program, by instance.
func secretFiles(n *enode, program, secret, value string) map[string]string {
	out := map[string]string{}
	dirs, _ := filepath.Glob(filepath.Join(n.rt, "programs", program, "i*"))
	for _, d := range dirs {
		if b, err := os.ReadFile(filepath.Join(d, "secrets", secret, value)); err == nil {
			out[filepath.Base(d)] = string(b)
		}
	}
	return out
}

// hasSecretFile reports whether every running instance of the program
// holds want, and at least one does.
func hasSecretFile(n *enode, program, secret, value, want string) bool {
	files := secretFiles(n, program, secret, value)
	if len(files) == 0 {
		return false
	}
	for _, v := range files {
		if v != want {
			return false
		}
	}
	return true
}

func noSecretFiles(n *enode, program string) bool {
	dirs, _ := filepath.Glob(filepath.Join(n.rt, "programs", program, "i*", "secrets"))
	return len(dirs) == 0
}

func secretStatus(n *enode, program, secret string) SecretStatus {
	for _, s := range n.d.SecretStatuses() {
		if s.Program == program && s.Secret == secret {
			return s
		}
	}
	return SecretStatus{}
}

func ownSecretSpec(t *testing.T, n *enode, name string) (*object.Version, *receive.SecretSpec) {
	t.Helper()
	v, err := n.d.ownSecret(name)
	if err != nil || v == nil {
		t.Fatalf("own Secret %s: %v", name, err)
	}
	spec, err := receive.ParseSecret(v)
	if err != nil {
		t.Fatal(err)
	}
	return v, spec
}

func recipients(spec *receive.SecretSpec) []string {
	var out []string
	for _, r := range spec.Recipients {
		out = append(out, r.Key)
	}
	return out
}

// grepTree reports the first file under root that contains needle.
func grepTree(root, needle string) string {
	found := ""
	_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || found != "" {
			return nil
		}
		if b, err := os.ReadFile(p); err == nil && bytes.Contains(b, []byte(needle)) {
			found = p
		}
		return nil
	})
	return found
}

func secretProg(name string, entries ...map[string]any) Manifest {
	return man(object.KindProgram, name, map[string]any{"path": sleeperExe, "secrets": entries})
}

// A Secret reaches the nodes its creator selects and nothing else: not an
// unselected node, not a program its creator did not deploy, not a node
// deselected later, not a replayed or substituted version. A node selected
// later gets the same epoch once the creator reseals; losing the creator's
// acceptance keeps the epoch a program already has.
func TestSecretsReachSelectedNodesOnly(t *testing.T) {
	logs := captureLogs(t)
	ns := meshOf(t, "laptop", "server", "home")
	f, a, h := ns[0], ns[1], ns[2]
	ctx := context.Background()
	fk, ak, hk := f.d.Node().Self(), a.d.Node().Self(), h.d.Node().Self()
	grant := func(kinds ...string) Manifest {
		return man(object.KindNodePolicy, "node", map[string]any{"accept": []any{
			map[string]any{"name": "laptop", "kinds": kinds, "from": map[string]any{"keys": []string{fk}}}}})
	}
	apply(t, a.d, grant("Program", "Secret"))
	apply(t, h.d, grant("Program", "Secret"))
	entry := map[string]any{"name": "db", "from": fk, "as": "file"}
	for _, n := range []*enode{a, h} {
		res, err := f.d.Apply(ctx, n.name, []Manifest{secretProg("app", entry)})
		if err != nil || res[0].Outcome != "committed" {
			t.Fatalf("deploy app to %s: %+v %v", n.name, res, err)
		}
	}
	// home's own operator names laptop's Secret in a program of its own;
	// laptop also lists that program. laptop did not deploy it.
	apply(t, h.d, secretProg("thief", entry))
	// server runs a program laptop deployed but the Secret does not list.
	if res, err := f.d.Apply(ctx, "server", []Manifest{secretProg("other", entry)}); err != nil || res[0].Outcome != "committed" {
		t.Fatalf("deploy other: %+v %v", res, err)
	}
	a.wantState("app", supervisor.StateRunning)
	a.wantState("other", supervisor.StateRunning)
	h.wantState("app", supervisor.StateRunning)
	h.wantState("thief", supervisor.StateRunning)

	// laptop endorses server as tier=prod; the Secret selects such nodes.
	if _, err := f.d.Node().Engine().EndorseServiceClaim(ak, "label:tier=prod", false); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "laptop sees its endorsement", func() bool {
		keys, _ := f.d.Node().Engine().SecretSelects(selector.NodeSelectors{{Endorsed: "label:tier=prod"}})
		return len(keys) == 1 && keys[0] == ak
	})
	programs := []string{"app", "thief"}
	ch, err := f.d.WriteSecret("db", secretInput{Nodes: selector.NodeSelectors{{Endorsed: "label:tier=prod"}}, Programs: &programs,
		Data: map[string][]byte{"password": []byte("hunter2-one")}})
	if err != nil || ch.Outcome != "committed" {
		t.Fatalf("create: %+v %v", ch, err)
	}
	_, spec := ownSecretSpec(t, f, "db")
	if got := recipients(spec); len(got) != 2 || !contains(got, fk) || !contains(got, ak) {
		t.Fatalf("recipients %v", got)
	}
	epoch1 := spec.Epoch
	testwait.For(t, "server's app gets the file", func() bool { return hasSecretFile(a, "app", "db", "password", "hunter2-one") })
	if fi, err := os.Stat(filepath.Join(a.rt, "programs", "app", a.wantState("app", supervisor.StateRunning).Instance, "secrets", "db", "password")); err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("file mode: %v %v", fi, err)
	}
	if s := secretStatus(a, "app", "db"); s.State != receive.SecretDelivered || s.Epoch != epoch1 {
		t.Fatalf("server app: %+v", s)
	}
	// The Secret reached home too, but home is not selected and cannot open it.
	testwait.For(t, "home has the version", func() bool {
		s := secretStatus(h, "app", "db")
		return s.State == receive.SecretUnavailable && strings.Contains(s.Reason, "does not select")
	})
	if s := secretStatus(a, "other", "db"); s.State != receive.SecretUnavailable || !strings.Contains(s.Reason, "does not list") {
		t.Fatalf("server other: %+v", s)
	}
	if s := secretStatus(h, "thief", "db"); s.State != receive.SecretUnavailable || !strings.Contains(s.Reason, "not deployed by") {
		t.Fatalf("home thief: %+v", s)
	}
	if !noSecretFiles(h, "app") || !noSecretFiles(h, "thief") || !noSecretFiles(a, "other") {
		t.Fatal("a secret file where none belongs")
	}
	hv := func() *object.Version {
		id := object.Identity{Kind: object.KindSecret, Scope: fk, Name: "db"}
		row, err := h.d.Node().Store().Version(id.Key(), fk)
		if err != nil {
			return nil
		}
		v, _ := h.d.Node().Store().Blob(row.Digest)
		return v
	}
	if v := hv(); v == nil {
		t.Fatal("home lacks the Secret")
	} else if _, _, err := h.d.openSecret(v); err == nil {
		t.Fatal("home opened a Secret not sealed to it")
	}
	if _, err := h.d.RevealSecret(fk, "db"); err == nil {
		t.Fatal("home revealed a Secret not sealed to it")
	}

	// laptop endorses home: laptop reseals on its own, same epoch, and home
	// gets it. The thief still does not.
	if _, err := f.d.Node().Engine().EndorseServiceClaim(hk, "label:tier=prod", false); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "home's app gets the file", func() bool { return hasSecretFile(h, "app", "db", "password", "hunter2-one") })
	old, spec := ownSecretSpec(t, f, "db")
	if spec.Epoch != epoch1 || len(spec.Recipients) != 3 {
		t.Fatalf("after adding home: epoch %s (was %s), recipients %v", spec.Epoch, epoch1, recipients(spec))
	}
	if !noSecretFiles(h, "thief") {
		t.Fatal("the thief got the secret")
	}
	oldRaw, _ := json.Marshal(old.Envelope)

	// laptop revokes server's endorsement: a new epoch without server, whose
	// program loses the file.
	if _, err := f.d.Node().Engine().EndorseServiceClaim(ak, "label:tier=prod", true); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "server loses the file", func() bool { return noSecretFiles(a, "app") })
	testwait.For(t, "laptop reseals without server", func() bool {
		_, spec = ownSecretSpec(t, f, "db")
		return !contains(recipients(spec), ak)
	})
	if spec.Epoch == epoch1 || len(spec.Recipients) != 2 {
		t.Fatalf("after deselecting server: epoch %s, recipients %v", spec.Epoch, recipients(spec))
	}
	epoch2 := spec.Epoch
	testwait.For(t, "home on the new epoch", func() bool { return secretStatus(h, "app", "db").Epoch == epoch2 })
	if !hasSecretFile(h, "app", "db", "password", "hunter2-one") {
		t.Fatal("home lost the value")
	}
	testwait.For(t, "server's status", func() bool { return secretStatus(a, "app", "db").State == receive.SecretUnavailable })

	// A peer replaying the old version (sealed to server) changes nothing.
	_, _ = a.d.Node().Engine().Receive(oldRaw)
	if err := a.d.reconcile(); err != nil {
		t.Fatal(err)
	}
	if s := secretStatus(a, "app", "db"); s.State != receive.SecretUnavailable || !noSecretFiles(a, "app") {
		t.Fatalf("after a replay: %+v", s)
	}

	// A creator that hands server the key sealed to home (a bug, or a
	// substitution) gives server nothing: the seal is bound to home.
	f.d.secretMu.Lock()
	_, err = f.d.Node().Engine().PublishSecret("db", func(uid string, prev *object.Version) (object.Object, error) {
		cur, _ := receive.ParseSecret(prev)
		forged := *cur
		forged.Nodes = selector.NodeSelectors{{Keys: []string{ak, hk}}}
		forged.Recipients = append([]receive.SecretRecipient{}, cur.Recipients...)
		forged.Recipients = append(forged.Recipients, receive.SecretRecipient{Key: ak, Sealed: cur.Sealed(hk)})
		raw, _ := json.Marshal(forged)
		return object.Object{Spec: raw}, nil
	})
	f.d.secretMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "server refuses the substituted key", func() bool {
		return secretStatus(a, "app", "db").State == secretBroken
	})
	if !noSecretFiles(a, "app") {
		t.Fatal("server wrote a file from a substituted key")
	}
	// Back to the endorsement selector; server is dropped again (new epoch).
	if _, err := f.d.WriteSecret("db", secretInput{Nodes: selector.NodeSelectors{{Endorsed: "label:tier=prod"}}}); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "server unavailable again", func() bool { return secretStatus(a, "app", "db").State == receive.SecretUnavailable })

	// New values: a new epoch, home's file follows.
	if _, err := f.d.WriteSecret("db", secretInput{Data: map[string][]byte{"password": []byte("hunter2-two")}}); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "home gets the new value", func() bool { return hasSecretFile(h, "app", "db", "password", "hunter2-two") })

	// home stops accepting Secrets from laptop: the program keeps the epoch
	// it has, but gets no newer one.
	apply(t, h.d, grant("Program"))
	testwait.For(t, "home keeps the delivery", func() bool { return secretStatus(h, "app", "db").State == receive.SecretKept })
	if _, err := f.d.WriteSecret("db", secretInput{Data: map[string][]byte{"password": []byte("hunter2-three")}}); err != nil {
		t.Fatal(err)
	}
	_, spec = ownSecretSpec(t, f, "db")
	testwait.For(t, "home has laptop's newest version", func() bool {
		v := hv()
		s, _ := receive.ParseSecret(v)
		return s != nil && s.Epoch == spec.Epoch
	})
	if err := h.d.reconcile(); err != nil {
		t.Fatal(err)
	}
	if !hasSecretFile(h, "app", "db", "password", "hunter2-two") {
		t.Fatalf("home's kept delivery changed: %v", secretFiles(h, "app", "db", "password"))
	}
	// A restart re-delivers the kept epoch.
	h.stop()
	h.start()
	h.sees(ns...)
	h.wantState("app", supervisor.StateRunning)
	testwait.For(t, "kept delivery after a restart", func() bool {
		return secretStatus(h, "app", "db").State == receive.SecretKept && hasSecretFile(h, "app", "db", "password", "hunter2-two")
	})
	// delete --by removes what laptop deployed and the kept delivery.
	if _, err := h.d.DeleteBy(ctx, "", fk); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "app gone from home", func() bool { _, ok := h.program("app"); return !ok })
	if recs, _ := h.d.Node().Store().MetaByPrefix("secret-delivery:"); len(recs) != 0 {
		t.Fatalf("delivery records after delete --by: %v", recs)
	}

	// No plaintext in any log line or in any state file of any node.
	for _, secret := range []string{"hunter2-one", "hunter2-two", "hunter2-three"} {
		if logs.Contains(secret) {
			t.Errorf("%s was logged", secret)
		}
		for _, n := range ns {
			if p := grepTree(filepath.Join(n.root, "s"), secret); p != "" {
				t.Errorf("%s is on disk at %s", secret, p)
			}
		}
	}
}

func contains(l []string, s string) bool {
	for _, x := range l {
		if x == s {
			return true
		}
	}
	return false
}

// One node, its own Secrets, all three deliveries: files, the service.sock
// API with notify, and env, which restarts the program on a new epoch.
func TestSecretDeliveryKinds(t *testing.T) {
	logs := captureLogs(t)
	n := meshOf(t, "laptop")[0]
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	self := n.d.Node().Self()
	apply(t, n.d,
		man(object.KindProgram, "app", map[string]any{"path": sleeperExe, "args": []string{"--serve", "app"}, "env": map[string]string{"TAKEN": "x"},
			"secrets": []any{
				map[string]any{"name": "files", "from": self, "as": "file", "onChange": "notify"},
				map[string]any{"name": "api", "from": self, "as": "api", "onChange": "notify"},
				map[string]any{"name": "envs", "from": self, "as": "env"},
			}}),
		service("app", "app", nil),
		// A program without a Service cannot use the API or notify.
		man(object.KindProgram, "plain", map[string]any{"path": sleeperExe, "secrets": []any{
			map[string]any{"name": "api", "from": self, "as": "api"},
		}}))
	nodes := selector.NodeSelectors{{Keys: []string{self}}}
	write := func(name string, data map[string]string, programs ...string) {
		t.Helper()
		in := secretInput{Nodes: nodes, Programs: &programs, Data: map[string][]byte{}}
		for k, v := range data {
			in.Data[k] = []byte(v)
		}
		if _, err := n.d.WriteSecret(name, in); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}
	write("files", map[string]string{"cert.pem": "file-value-1", "key": "file-key-1"}, "app")
	write("api", map[string]string{"token": "api-value-1"}, "app", "plain")
	write("envs", map[string]string{"DB_PASSWORD": "env-value-1"}, "app")
	p := n.wantState("app", supervisor.StateRunning)
	testwait.For(t, "files", func() bool {
		return hasSecretFile(n, "app", "files", "cert.pem", "file-value-1") && hasSecretFile(n, "app", "files", "key", "file-key-1")
	})
	if s := secretStatus(n, "plain", "api"); s.State != secretRefused {
		t.Fatalf("api without a Service: %+v", s)
	}

	// The environment, on Linux where /proc shows it.
	envOf := func(pid int) string {
		b, _ := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/environ")
		return "\x00" + string(b)
	}
	// Writing envs restarted the program if it was already running: wait
	// for the instance that has the value, and talk to that one.
	settled := func(p ProgramStatus) bool {
		n.d.mu.Lock()
		want := n.d.programs["app"].Digest
		n.d.mu.Unlock()
		for _, in := range p.Instances {
			if in.Current && in.Spec == want && in.Instance == p.Instance {
				return true
			}
		}
		return false
	}
	testwait.For(t, "env", func() bool {
		p = n.wantState("app", supervisor.StateRunning)
		return settled(p) && (runtime.GOOS != "linux" || strings.Contains(envOf(p.PID), "\x00DB_PASSWORD=env-value-1\x00"))
	})
	t.Setenv("WARREN_INSTANCE", p.Instance)
	c, err := client.New(filepath.Join(n.rt, "programs", "app"))
	if err != nil {
		t.Fatal(err)
	}
	var sec client.Secret
	testwait.For(t, "the API answers", func() bool {
		sec, err = c.Secret(ctx, "api")
		return err == nil
	})
	if string(sec.Data["token"]) != "api-value-1" || sec.From != self {
		t.Fatalf("api secret: %+v", sec)
	}
	for _, name := range []string{"files", "envs", "nope"} {
		var e *client.Error
		if _, err := c.Secret(ctx, name); !errors.As(err, &e) || e.Status != 404 {
			t.Errorf("GET %s (not as: api): %v", name, err)
		}
	}
	refs, ver, err := c.Secrets(ctx, "")
	if err != nil || len(refs) != 3 {
		t.Fatalf("refs: %+v %v", refs, err)
	}

	// notify: a new api epoch is announced and served, without a restart.
	pid := p.PID
	watched := make(chan string, 1)
	go func() {
		_, v, _ := c.Secrets(ctx, ver)
		watched <- v
	}()
	write("api", map[string]string{"token": "api-value-2"}, "app", "plain")
	if got, _ := testwait.Recv(t, watched, "the secrets watch to answer after the change"); got == ver {
		t.Fatal("watch answered without a change")
	}
	if sec, err := c.Secret(ctx, "api"); err != nil || string(sec.Data["token"]) != "api-value-2" {
		t.Fatalf("api after the change: %+v %v", sec, err)
	}
	write("files", map[string]string{"cert.pem": "file-value-2"}, "app")
	testwait.For(t, "files follow, the stale one goes", func() bool {
		return hasSecretFile(n, "app", "files", "cert.pem", "file-value-2") && len(secretFiles(n, "app", "files", "key")) == 0
	})
	if p := n.wantState("app", supervisor.StateRunning); p.PID != pid {
		t.Fatalf("notify entries restarted the program (%d, was %d)", p.PID, pid)
	}

	// env: a new epoch restarts the program with the new value.
	write("envs", map[string]string{"DB_PASSWORD": "env-value-2"}, "app")
	testwait.For(t, "restart with the new env", func() bool {
		p := n.wantState("app", supervisor.StateRunning)
		return p.PID != pid && (runtime.GOOS != "linux" || strings.Contains(envOf(p.PID), "\x00DB_PASSWORD=env-value-2\x00"))
	})

	// An env value that clashes with the Program's env is refused.
	write("envs", map[string]string{"TAKEN": "y"}, "app")
	testwait.For(t, "clash refused", func() bool { return secretStatus(n, "app", "envs").State == secretRefused })

	// The creator reveals its own Secret.
	v, err := n.d.RevealSecret("", "api")
	if err != nil || string(v.Data["token"]) != "api-value-2" {
		t.Fatalf("reveal: %+v %v", v, err)
	}

	// Deleting the Secret stops every delivery.
	if _, err := n.d.Delete(ctx, "", []ObjectRef{{Kind: object.KindSecret, Name: "files"}}); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "files removed", func() bool { return noSecretFiles(n, "app") })

	for _, secret := range []string{"file-value-1", "file-value-2", "api-value-1", "api-value-2", "env-value-1", "env-value-2"} {
		if logs.Contains(secret) {
			t.Errorf("%s was logged", secret)
		}
		if p := grepTree(filepath.Join(n.root, "s"), secret); p != "" {
			t.Errorf("%s is on disk at %s", secret, p)
		}
	}
}

// One Secret whose key opens but whose values do not decrypt (a value
// encrypted under another name) is undecryptable for its entry only: other
// programs keep running, and a program applied afterwards still starts.
func TestUndecryptableValueIsIsolated(t *testing.T) {
	n := meshOf(t, "laptop")[0]
	self := n.d.Node().Self()
	apply(t, n.d,
		secretProg("bad", map[string]any{"name": "broken", "from": self, "as": "file"}),
		secretProg("good", map[string]any{"name": "fine", "from": self, "as": "file"}),
		prog("plain", sleeperExe))
	nodes := selector.NodeSelectors{{Keys: []string{self}}}
	write := func(name, program string) {
		t.Helper()
		programs := []string{program}
		if _, err := n.d.WriteSecret(name, secretInput{Nodes: nodes, Programs: &programs,
			Data: map[string][]byte{"a": []byte("value-a"), "b": []byte("value-b")}}); err != nil {
			t.Fatal(err)
		}
	}
	write("fine", "good")
	testwait.For(t, "good gets its file", func() bool { return hasSecretFile(n, "good", "fine", "a", "value-a") })
	// Re-sign "broken" with a value moved to another name.
	write("broken", "bad")
	testwait.For(t, "bad gets its file", func() bool { return hasSecretFile(n, "bad", "broken", "a", "value-a") })
	_, err := n.d.node.Engine().PublishSecret("broken", func(uid string, prev *object.Version) (object.Object, error) {
		spec, err := receive.ParseSecret(prev)
		if err != nil {
			return object.Object{}, err
		}
		spec.Data["a"], spec.Data["b"] = spec.Data["b"], spec.Data["a"]
		raw, err := json.Marshal(spec)
		return object.Object{Spec: raw}, err
	})
	if err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "undecryptable", func() bool { return secretStatus(n, "bad", "broken").State == secretBroken })
	testwait.For(t, "bad's files go", func() bool { return noSecretFiles(n, "bad") })

	// A program applied now still starts, and the others keep running.
	apply(t, n.d, prog("later", sleeperExe))
	n.wantState("later", supervisor.StateRunning)
	n.wantState("good", supervisor.StateRunning)
	n.wantState("plain", supervisor.StateRunning)
	n.wantState("bad", supervisor.StateRunning)
	if !hasSecretFile(n, "good", "fine", "a", "value-a") {
		t.Fatal("good lost its file")
	}
}

// The supervisor registers every instance on every tick; secrets/ is only
// opened and written when the deliveries of that instance changed.
func TestInstanceSecretsWrittenOnChange(t *testing.T) {
	n := meshOf(t, "laptop")[0]
	self := n.d.Node().Self()
	apply(t, n.d,
		secretProg("app", map[string]any{"name": "db", "from": self, "as": "file", "onChange": "notify"}),
		service("app", "app", nil),
		prog("plain", sleeperExe))
	nodes := selector.NodeSelectors{{Keys: []string{self}}}
	programs := []string{"app"}
	write := func(v string) {
		t.Helper()
		if _, err := n.d.WriteSecret("db", secretInput{Nodes: nodes, Programs: &programs, Data: map[string][]byte{"k": []byte(v)}}); err != nil {
			t.Fatal(err)
		}
	}
	write("one")
	n.wantState("plain", supervisor.StateRunning)
	testwait.For(t, "file", func() bool { return hasSecretFile(n, "app", "db", "k", "one") })
	// Let the instances settle, then watch several ticks.
	time.Sleep(time.Second) // testwait:ok settle before counting tree writes; needs product hook (a signal that instances finished their first delivery)
	before := n.d.secrets.treeWrites.Load()
	time.Sleep(time.Second) // testwait:ok negative check, no tree writes across several ticks
	if after := n.d.secrets.treeWrites.Load(); after != before {
		t.Fatalf("secrets/ was written %d times with nothing changed", after-before)
	}
	write("two")
	testwait.For(t, "file follows", func() bool { return hasSecretFile(n, "app", "db", "k", "two") })
	if n.d.secrets.treeWrites.Load() == before {
		t.Fatal("a changed delivery did not write")
	}
}

// A transient write failure removes the old tree, shows in status, and
// heals by itself without any change of the delivery.
func TestFailedSecretWriteHeals(t *testing.T) {
	n := meshOf(t, "laptop")[0]
	self := n.d.Node().Self()
	apply(t, n.d, secretProg("app", map[string]any{"name": "db", "from": self, "as": "file", "onChange": "notify"}), service("app", "app", nil))
	nodes := selector.NodeSelectors{{Keys: []string{self}}}
	programs := []string{"app"}
	write := func(v string) {
		t.Helper()
		if _, err := n.d.WriteSecret("db", secretInput{Nodes: nodes, Programs: &programs, Data: map[string][]byte{"k": []byte(v)}}); err != nil {
			t.Fatal(err)
		}
	}
	write("one")
	testwait.For(t, "file", func() bool { return hasSecretFile(n, "app", "db", "k", "one") })
	testwait.For(t, "delivered", func() bool { return secretStatus(n, "app", "db").State == receive.SecretDelivered })

	n.d.secrets.files.Lock()
	n.d.secrets.writeHook = func() error { return errors.New("disk full") }
	n.d.secrets.files.Unlock()
	write("two")
	testwait.For(t, "write-failed and the old tree gone", func() bool {
		s := secretStatus(n, "app", "db")
		return s.State == secretWriteFailed && strings.Contains(s.Reason, "disk full") && noSecretFiles(n, "app")
	})
	n.d.secrets.files.Lock()
	n.d.secrets.writeHook = nil
	n.d.secrets.files.Unlock()
	testwait.For(t, "healed", func() bool {
		return hasSecretFile(n, "app", "db", "k", "two") && secretStatus(n, "app", "db").State == receive.SecretDelivered
	})
}

// Env values must be UTF-8 text without NUL: anything else is refused.
func TestEnvSecretValuesMustBeText(t *testing.T) {
	n := meshOf(t, "laptop")[0]
	self := n.d.Node().Self()
	apply(t, n.d, secretProg("app",
		map[string]any{"name": "badutf", "from": self, "as": "env"},
		map[string]any{"name": "nul", "from": self, "as": "env"},
		map[string]any{"name": "ok", "from": self, "as": "env"}))
	nodes := selector.NodeSelectors{{Keys: []string{self}}}
	programs := []string{"app"}
	for name, v := range map[string]string{"badutf": "x\xff\xfe", "nul": "a\x00b", "ok": "héllo"} {
		if _, err := n.d.WriteSecret(name, secretInput{Nodes: nodes, Programs: &programs, Data: map[string][]byte{"VAL_" + strings.ToUpper(name): []byte(v)}}); err != nil {
			t.Fatal(err)
		}
	}
	testwait.For(t, "refused", func() bool {
		return secretStatus(n, "app", "badutf").State == secretRefused && secretStatus(n, "app", "nul").State == secretRefused &&
			secretStatus(n, "app", "ok").State == receive.SecretDelivered
	})
	if r := secretStatus(n, "app", "badutf").Reason; !strings.Contains(r, "UTF-8") {
		t.Fatalf("reason %q", r)
	}
}

// A secret rotation is written into the instances the supervisor reports
// and into a newly registered one, but not into an instance whose ended
// report Warren ignored (another launch) or never received: the supervisor
// removed its secrets, and it is in no later report.
func TestSecretsNotWrittenIntoEndedInstanceDir(t *testing.T) {
	n := meshOf(t, "laptop")[0]
	self := n.d.Node().Self()
	apply(t, n.d,
		secretProg("app", map[string]any{"name": "db", "from": self, "as": "file", "onChange": "notify"}),
		service("app", "app", nil),
		prog("plain", sleeperExe))
	nodes := selector.NodeSelectors{{Keys: []string{self}}}
	programs := []string{"app"}
	write := func(v string) {
		t.Helper()
		if _, err := n.d.WriteSecret("db", secretInput{Nodes: nodes, Programs: &programs, Data: map[string][]byte{"k": []byte(v)}}); err != nil {
			t.Fatal(err)
		}
	}
	write("one")
	testwait.For(t, "file", func() bool { return hasSecretFile(n, "app", "db", "k", "one") })
	testwait.For(t, "first status report swept", func() bool {
		n.d.instanceMu.Lock()
		defer n.d.instanceMu.Unlock()
		return n.d.instancesSwept
	})
	// A newly registered instance has its secrets before it starts.
	launch := supervisor.Nonce()
	if _, err := n.d.registerInstance(supervisor.InstanceRequest{Program: "app", Instance: "i50", Launch: launch}, ""); err != nil {
		t.Fatal(err)
	}
	secrets := filepath.Join(n.d.programDir("app"), "i50", "secrets")
	if !exists(secrets) {
		t.Fatal("a newly registered instance has no secrets")
	}
	// It runs, then ends, and the ended
	// report is for another launch, so Warren ignores it. The instance is in
	// no later report.
	n.d.instanceStatus([]supervisor.Status{{ID: "app", Instance: "i50", Launch: launch, State: supervisor.StateRunning}})
	n.d.instanceStatus([]supervisor.Status{{ID: "app", Instance: "i50", Launch: supervisor.Nonce(), State: supervisor.StateEnded}})
	if !exists(filepath.Dir(secrets)) {
		t.Fatal("the ended report of another launch removed the instance directory")
	}
	write("two")
	testwait.For(t, "file follows", func() bool {
		files := secretFiles(n, "app", "db", "k")
		for id, v := range files {
			if id != "i50" && v != "two" {
				return false
			}
		}
		return len(files) > 1
	})
	if b, err := os.ReadFile(filepath.Join(secrets, "db", "k")); err != nil || string(b) != "one" {
		t.Fatalf("a rotation reached an ended instance: %q, %v", b, err)
	}
}

// Reading this node's own Secret while it is being resealed never fails: the
// version row and its blob are two reads, and a reseal between them removes
// the old blob.
func TestOwnSecretReadDuringReseal(t *testing.T) {
	n := meshOf(t, "laptop")[0]
	self := n.d.Node().Self()
	apply(t, n.d, secretProg("app", map[string]any{"name": "db", "from": self, "as": "file", "onChange": "notify"}))
	nodes := selector.NodeSelectors{{Keys: []string{self}}}
	programs := []string{"app"}
	if _, err := n.d.WriteSecret("db", secretInput{Nodes: nodes, Programs: &programs, Data: map[string][]byte{"k": []byte("0")}}); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 1; i <= 60; i++ {
			if _, err := n.d.WriteSecret("db", secretInput{Data: map[string][]byte{"k": []byte(strconv.Itoa(i))}}); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	for {
		select {
		case <-done:
			return
		default:
		}
		if v, err := n.d.ownSecret("db"); err != nil || v == nil {
			t.Fatalf("own Secret read during a reseal: %v, %v", v, err)
		}
	}
}
