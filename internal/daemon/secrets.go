package daemon

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/internal/seal"
	"github.com/warren-mesh/warren-mesh/internal/svc"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
)

// Secret delivery on this node. The reconciler asks
// the engine's gate which Secret version each committed Program's `secrets`
// entry gets, keeps only that ciphertext in memory, and opens it with the
// node key where it is used: files written into each instance directory
// (secrets/<secret>/<value>, 0600), the service.sock API, or the
// environment the supervisor starts the program with. Plaintext is never
// logged, never published, and never part of a digest.

// Delivery states besides the gate's.
const (
	// secretRefused: the entry asks for something this node will not do
	// (the API or notify without a Service, an unusable environment name).
	secretRefused = "refused"
	// secretBroken: the delivered version does not open with this node's
	// key (a creator's bug or a tampered version).
	secretBroken = "undecryptable"
)

// SecretStatus is one Program `secrets` entry in `warren status`.
type SecretStatus struct {
	Program  string `json:"program"`
	Secret   string `json:"secret"`
	From     string `json:"from"`
	As       string `json:"as"`
	OnChange string `json:"onChange"`
	// State is delivered, kept (the creator lost membership or acceptance;
	// the epoch it delivered stays until the entry or Program goes or
	// `warren delete --by` runs), unavailable, refused or undecryptable.
	State  string `json:"state"`
	Reason string `json:"reason,omitempty"`
	Epoch  string `json:"epoch,omitempty"`
}

// secretUse is one entry with what this node delivers for it.
type secretUse struct {
	SecretStatus
	version *object.Version
}

// secretBook is the delivery state the reconciler last computed.
type secretBook struct {
	mu   sync.Mutex
	uses map[string][]secretUse // by program
	fp   string
	ver  uint64
	ch   chan struct{}
	// opened remembers, per version digest, why it does not decrypt with
	// this node's key ("" when every value does).
	opened map[string]openCheck
	// written is the file-delivery fingerprint last written into each
	// instance directory ("program/instance"), so unchanged deliveries are
	// not opened and written again; guarded by files.
	written map[string]string
	// failed holds the instances whose secrets/ could not be written, with
	// the retry schedule; guarded by files.
	failed map[instanceKey]*writeFailure
	// writeHook fails a tree write in tests; guarded by files.
	writeHook func() error
	// treeWrites counts secrets/ tree syncs (a test counter).
	treeWrites atomic.Int64
	// files serializes writing secrets/ directories.
	files sync.Mutex
}

var envNameRE = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// evaluateSecrets runs the gate for every committed Program's entries,
// stores the result, and returns its fingerprint (recMu held).
func (d *Daemon) evaluateSecrets(objs []object.Object) (string, error) {
	hasService := map[string]bool{}
	programEnv := map[string]map[string]string{}
	type entry struct {
		program string
		s       supervisor.Secret
	}
	var entries []entry
	for _, o := range objs {
		switch o.Kind {
		case object.KindService:
			var s roleSpec
			if json.Unmarshal(o.Spec, &s) == nil {
				hasService[s.Program] = true
			}
		case object.KindProgram:
			var spec supervisor.ProgramSpec
			if json.Unmarshal(o.Spec, &spec) != nil {
				continue
			}
			programEnv[o.Metadata.Name] = spec.Env
			for _, s := range spec.Secrets {
				if s.OnChange == "" {
					s.OnChange = "restart"
				}
				entries = append(entries, entry{o.Metadata.Name, s})
			}
		}
	}
	uses := map[string][]secretUse{}
	var gate []receive.SecretEntry
	for _, en := range entries {
		u := secretUse{SecretStatus: SecretStatus{Program: en.program, Secret: en.s.Name, From: en.s.From, As: en.s.As,
			OnChange: en.s.OnChange, State: receive.SecretUnavailable}}
		switch {
		case en.s.As == "api" && !hasService[en.program]:
			u.State, u.Reason = secretRefused, "as: api needs a Service for the program"
		case en.s.OnChange == "notify" && !hasService[en.program]:
			u.State, u.Reason = secretRefused, "onChange: notify needs a Service for the program"
		case en.s.As == "env" && en.s.OnChange == "notify":
			u.State, u.Reason = secretRefused, "env delivery always restarts; onChange: notify is refused"
		}
		// A refused entry still goes to the gate, which delivers nothing
		// for it but keeps its delivery record until the entry or Program
		// goes.
		gate = append(gate, receive.SecretEntry{Program: en.program, Name: en.s.Name, From: en.s.From, Refused: u.State == secretRefused})
		uses[en.program] = append(uses[en.program], u)
	}
	var answers []receive.SecretDelivery
	if d.node.Mesh() != "" {
		var err error
		if answers, err = d.node.Engine().SecretDeliveries(gate); err != nil {
			return "", err
		}
	}
	d.secrets.mu.Lock()
	opened := d.secrets.opened
	d.secrets.mu.Unlock()
	nextOpened := map[string]openCheck{}
	for _, a := range answers {
		list := uses[a.Program]
		i := slices.IndexFunc(list, func(u secretUse) bool { return u.Secret == a.Name })
		if i < 0 {
			continue
		}
		u := &list[i]
		if u.State == secretRefused {
			continue
		}
		u.State, u.Reason = a.State, a.Reason
		if a.Version == nil {
			continue
		}
		spec, err := receive.ParseSecret(a.Version)
		if err != nil {
			u.State, u.Reason = secretBroken, "the version does not parse"
			continue
		}
		digest := a.Version.Digest.String()
		// Every value is decrypted once per digest: one that does not
		// open (a bad key, or a value encrypted under another name) makes
		// the entry undecryptable, so nothing is delivered from it and no
		// later step fails on it.
		check, seen := opened[digest]
		if !seen {
			if values, _, err := d.openSecret(a.Version); err != nil {
				check.broken = "the version does not decrypt with this node's key"
			} else {
				for name, v := range values {
					if !utf8.Valid(v) || bytes.IndexByte(v, 0) >= 0 {
						check.badEnv = fmt.Sprintf("value %q is not valid UTF-8 text without NUL, so it cannot be an environment value", name)
						break
					}
				}
				zeroValues(values)
			}
		}
		nextOpened[digest] = check
		if check.broken != "" {
			u.State, u.Reason = secretBroken, check.broken
			continue
		}
		u.version, u.Epoch = a.Version, spec.Epoch
		if u.As == "env" {
			problem := envProblem(spec, programEnv[a.Program], list, i)
			if problem == "" {
				problem = check.badEnv
			}
			if problem != "" {
				u.State, u.Reason, u.version, u.Epoch = secretRefused, problem, nil, ""
			}
		}
	}
	var b strings.Builder
	programs := make([]string, 0, len(uses))
	for p := range uses {
		programs = append(programs, p)
	}
	slices.Sort(programs)
	for _, p := range programs {
		for _, u := range uses[p] {
			digest := ""
			if u.version != nil {
				digest = u.version.Digest.String()
			}
			fmt.Fprintf(&b, "%s/%s %s %s %s %s %s %s\n", p, u.Secret, u.From, u.As, u.OnChange, u.State, u.Reason, digest)
		}
	}
	fp := b.String()
	d.secrets.mu.Lock()
	d.secrets.uses, d.secrets.opened = uses, nextOpened
	if fp != d.secrets.fp {
		d.secrets.fp = fp
		d.secrets.ver++
		if d.secrets.ch != nil {
			close(d.secrets.ch)
		}
		d.secrets.ch = make(chan struct{})
	}
	d.secrets.mu.Unlock()
	return fp, nil
}

// envProblem checks the value names of an env entry: each is a portable
// environment name, none is Warren's, set by the Program's env, or set by
// an earlier env entry of the same Program.
func envProblem(spec *receive.SecretSpec, env map[string]string, list []secretUse, at int) string {
	taken := map[string]bool{}
	for k := range env {
		taken[strings.ToUpper(k)] = true
	}
	for j := range at {
		if list[j].As != "env" || list[j].version == nil {
			continue
		}
		if prev, err := receive.ParseSecret(list[j].version); err == nil {
			for name := range prev.Data {
				taken[strings.ToUpper(name)] = true
			}
		}
	}
	for name := range spec.Data {
		switch {
		case !envNameRE.MatchString(name):
			return fmt.Sprintf("value %q is not an environment variable name", name)
		case strings.HasPrefix(strings.ToUpper(name), "WARREN_"):
			return fmt.Sprintf("value %q uses Warren's WARREN_ prefix", name)
		case taken[strings.ToUpper(name)]:
			return fmt.Sprintf("value %q is already set in the program's environment", name)
		}
	}
	return ""
}

// openSecretKey opens this node's sealed data key of a version.
func (d *Daemon) openSecretKey(v *object.Version, spec *receive.SecretSpec) ([]byte, error) {
	self := d.node.Self()
	sealed := spec.Sealed(self)
	if sealed == "" {
		return nil, errors.New("not sealed to this node")
	}
	epoch, err := base64.RawURLEncoding.DecodeString(spec.Epoch)
	if err != nil {
		return nil, err
	}
	priv, err := d.node.Key().X25519()
	if err != nil {
		return nil, err
	}
	return seal.OpenKey(seal.Binding{Mesh: v.Mesh, UID: v.Object.Metadata.UID, Epoch: epoch}, self, priv, sealed)
}

// openSecret decrypts every value of a version this node is a recipient
// of. The caller zeroes the values (zeroValues).
func (d *Daemon) openSecret(v *object.Version) (map[string][]byte, *receive.SecretSpec, error) {
	spec, err := receive.ParseSecret(v)
	if err != nil {
		return nil, nil, err
	}
	key, err := d.openSecretKey(v, spec)
	if err != nil {
		return nil, nil, err
	}
	defer seal.Zero(key)
	epoch, _ := base64.RawURLEncoding.DecodeString(spec.Epoch)
	b := seal.Binding{Mesh: v.Mesh, UID: v.Object.Metadata.UID, Epoch: epoch}
	out := make(map[string][]byte, len(spec.Data))
	for name, enc := range spec.Data {
		plain, err := seal.DecryptValue(b, key, name, enc)
		if err != nil {
			zeroValues(out)
			return nil, nil, fmt.Errorf("value %q: %w", name, err)
		}
		out[name] = plain
	}
	return out, spec, nil
}

func zeroValues(m map[string][]byte) {
	for _, b := range m {
		seal.Zero(b)
	}
}

// uses returns a copy of the program's entries.
func (d *Daemon) secretUses(program string) []secretUse {
	d.secrets.mu.Lock()
	defer d.secrets.mu.Unlock()
	return slices.Clone(d.secrets.uses[program])
}

// secretLaunch is what a Program's secrets add to its desired entry: a
// marker that changes the digest when the program must restart (an env
// entry or an `onChange: restart` entry got another epoch, or lost its
// delivery), and the env values.
func (d *Daemon) secretLaunch(program string) (marker string, env map[string]string, err error) {
	var b strings.Builder
	for _, u := range d.secretUses(program) {
		if u.As != "env" && u.OnChange != "restart" {
			continue
		}
		epoch := "-"
		if u.version != nil {
			epoch = u.Epoch
		}
		fmt.Fprintf(&b, "\x00secret %s %s %s", u.Secret, u.As, epoch)
		if u.As != "env" || u.version == nil {
			continue
		}
		values, _, err := d.openSecret(u.version)
		if err != nil {
			return "", nil, fmt.Errorf("secret %s: %w", u.Secret, err)
		}
		if env == nil {
			env = map[string]string{}
		}
		for name, v := range values {
			env[name] = string(v)
		}
		zeroValues(values)
	}
	return b.String(), env, nil
}

var instanceDirRE = regexp.MustCompile(`^i[1-9][0-9]{0,8}$`)

// secretInstances is whether the first status report has swept, and the
// instances that may receive secret files: those of the latest status
// report and the registered ones no report has listed yet.
func (d *Daemon) secretInstances() (swept bool, known map[string]map[string]bool) {
	d.instanceMu.Lock()
	defer d.instanceMu.Unlock()
	known = map[string]map[string]bool{}
	for program, ids := range d.instanceLive {
		known[program] = maps.Clone(ids)
	}
	for key := range d.instancePending {
		program, id, _ := strings.Cut(key, "/")
		if known[program] == nil {
			known[program] = map[string]bool{}
		}
		known[program][id] = true
	}
	return d.instancesSwept, known
}

// syncSecretFiles makes the secrets/ directory of every instance directory
// of every program match the file deliveries: registered instances, and
// directories a previous run left that the supervisor has not reported yet
// (recMu held). Once the first status report has swept those, a directory
// of an instance that is neither registered and not yet reported nor in
// the latest status report (it ended, and the supervisor dropped its ended
// entry or Warren ignored it) gets no new files: its process is gone, and
// its directory (with what it holds) goes when Warren next sees its ended
// report or restarts.
func (d *Daemon) syncSecretFiles() error {
	swept, known := d.secretInstances()
	targets := map[string][]string{}
	for program := range d.run.dirs {
		ents, err := os.ReadDir(d.programDir(program))
		if err != nil {
			continue
		}
		for _, e := range ents {
			if e.IsDir() && instanceDirRE.MatchString(e.Name()) && (!swept || known[program][e.Name()]) {
				targets[program] = append(targets[program], e.Name())
			}
		}
	}
	var errs []error
	for program, instances := range targets {
		for _, instance := range instances {
			if err := d.writeInstanceSecrets(program, instance, false); err != nil {
				errs = append(errs, fmt.Errorf("secrets of %s/%s: %w", program, instance, err))
			}
		}
	}
	return errors.Join(errs...)
}

// openCheck is what decrypting a version once showed: why it does not
// decrypt, and why its values cannot be environment values.
type openCheck struct{ broken, badEnv string }

type instanceKey struct{ program, instance string }

// writeFailure is a failed secrets/ write: it is retried with a doubling
// delay (1s up to 60s) whatever else changes.
type writeFailure struct {
	err     string
	delay   time.Duration
	retryAt time.Time
	fp      string
}

// secretWriteFailed is the state of a file entry whose delivery could not
// be written into an instance directory.
const secretWriteFailed = "write-failed"

// fileFingerprint identifies the file deliveries of a program: which
// version of which entry is to be written.
func fileFingerprint(uses []secretUse) string {
	var b strings.Builder
	for _, u := range uses {
		if u.As == "file" && u.version != nil {
			fmt.Fprintf(&b, "%s %s\n", u.Secret, u.version.Digest.String())
		}
	}
	return b.String()
}

// writeInstanceSecrets writes the program's file deliveries into one
// instance directory and removes everything else under its secrets/ (which
// is reserved for Warren). With onlyIfChanged it does nothing when that
// instance already holds the current deliveries, or when a failed write is
// not yet due for a retry. A failure removes the tree (an older epoch must
// not stay while status shows a newer one) and schedules a retry.
func (d *Daemon) writeInstanceSecrets(program, instance string, onlyIfChanged bool) error {
	d.secrets.files.Lock()
	defer d.secrets.files.Unlock()
	uses := d.secretUses(program)
	fp := fileFingerprint(uses)
	key := instanceKey{program, instance}
	if onlyIfChanged {
		if f := d.secrets.failed[key]; f != nil {
			if f.fp == fp && time.Now().Before(f.retryAt) {
				return nil
			}
		} else if last, ok := d.secrets.written[program+"/"+instance]; ok && last == fp {
			return nil
		}
	}
	err := d.writeInstanceSecretsLocked(program, instance, uses)
	delete(d.secrets.written, program+"/"+instance)
	if err == nil {
		delete(d.secrets.failed, key)
		if d.secrets.written == nil {
			d.secrets.written = map[string]string{}
		}
		d.secrets.written[program+"/"+instance] = fp
		return nil
	}
	if root, rerr := os.OpenRoot(filepath.Join(d.programDir(program), instance)); rerr == nil {
		_ = root.RemoveAll("secrets")
		root.Close()
	}
	if d.secrets.failed == nil {
		d.secrets.failed = map[instanceKey]*writeFailure{}
	}
	f := d.secrets.failed[key]
	if f == nil {
		f = &writeFailure{delay: time.Second}
		d.secrets.failed[key] = f
	} else {
		f.delay = min(2*f.delay, time.Minute)
	}
	f.err, f.fp, f.retryAt = err.Error(), fp, time.Now().Add(f.delay)
	return err
}

func (d *Daemon) writeInstanceSecretsLocked(program, instance string, uses []secretUse) error {
	files := map[string]map[string][]byte{}
	defer func() {
		for _, values := range files {
			zeroValues(values)
		}
	}()
	for _, u := range uses {
		if u.As != "file" || u.version == nil {
			continue
		}
		values, _, err := d.openSecret(u.version)
		if err != nil {
			return fmt.Errorf("secret %s: %w", u.Secret, err)
		}
		files[u.Secret] = values
	}
	dir := filepath.Join(d.programDir(program), instance)
	if _, err := os.Lstat(dir); errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	d.secrets.treeWrites.Add(1)
	if d.secrets.writeHook != nil {
		if err := d.secrets.writeHook(); err != nil {
			return err
		}
	}
	return writeSecretTree(dir, files)
}

// retrySecretFiles retries the instances whose write failed and is due.
func (d *Daemon) retrySecretFiles() {
	d.secrets.files.Lock()
	var due []instanceKey
	for k, f := range d.secrets.failed {
		if !time.Now().Before(f.retryAt) {
			due = append(due, k)
		}
	}
	d.secrets.files.Unlock()
	swept, known := d.secretInstances()
	for _, k := range due {
		if swept && !known[k.program][k.instance] {
			// An instance no report lists any more: its secrets are gone
			// for good, and a retry would write them back.
			d.secrets.files.Lock()
			delete(d.secrets.failed, k)
			d.secrets.files.Unlock()
			continue
		}
		if err := d.writeInstanceSecrets(k.program, k.instance, true); err != nil {
			d.log.Warn("retry instance secrets", "program", k.program, "instance", k.instance, "err", err)
		}
	}
}

// instanceFailures lists the failed instances of every program with the
// reason (files lock, so never called with secrets.mu held).
func (d *Daemon) instanceFailures() map[string]string {
	d.secrets.files.Lock()
	defer d.secrets.files.Unlock()
	parts := map[string][]string{}
	for k, f := range d.secrets.failed {
		parts[k.program] = append(parts[k.program], fmt.Sprintf("instance %s: %s", k.instance, f.err))
	}
	out := map[string]string{}
	for p, list := range parts {
		slices.Sort(list)
		out[p] = strings.Join(list, "; ")
	}
	return out
}

// writeSecretTree writes secrets/<secret>/<value> (directories 0700, files
// 0600) under dir through an os.Root, so a symlink planted anywhere under
// dir cannot send a write outside it, and removes whatever else is there.
func writeSecretTree(dir string, files map[string]map[string][]byte) error {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	if len(files) == 0 {
		if err := root.RemoveAll("secrets"); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		return nil
	}
	if err := ensureDir(root, "secrets"); err != nil {
		return err
	}
	if err := prune(root, "secrets", func(name string) bool { _, ok := files[name]; return ok }); err != nil {
		return err
	}
	for secret, values := range files {
		sdir := filepath.Join("secrets", secret)
		if err := ensureDir(root, sdir); err != nil {
			return err
		}
		if err := prune(root, sdir, func(name string) bool { _, ok := values[name]; return ok }); err != nil {
			return err
		}
		for name, v := range values {
			if err := writeSecretFile(root, filepath.Join(sdir, name), v); err != nil {
				return err
			}
		}
	}
	return nil
}

// ensureDir makes name a private directory, replacing anything that is not
// a directory (a symlink included).
func ensureDir(root *os.Root, name string) error {
	fi, err := root.Lstat(name)
	if err == nil && !fi.IsDir() {
		if err := root.RemoveAll(name); err != nil {
			return err
		}
		err = fs.ErrNotExist
	}
	if errors.Is(err, fs.ErrNotExist) {
		if err := root.Mkdir(name, 0o700); err != nil {
			return err
		}
		return nil
	}
	if err != nil {
		return err
	}
	return root.Chmod(name, 0o700)
}

// prune removes the entries of dir that keep does not want.
func prune(root *os.Root, dir string, keep func(string) bool) error {
	f, err := root.Open(dir)
	if err != nil {
		return err
	}
	names, err := f.Readdirnames(-1)
	f.Close()
	if err != nil {
		return err
	}
	for _, n := range names {
		if !keep(n) {
			if err := root.RemoveAll(filepath.Join(dir, n)); err != nil {
				return err
			}
		}
	}
	return nil
}

// writeSecretFile replaces name with data unless it already holds exactly
// that, through a temporary file and a rename.
func writeSecretFile(root *os.Root, name string, data []byte) error {
	if fi, err := root.Lstat(name); err == nil && fi.Mode().IsRegular() && fi.Mode().Perm() == 0o600 {
		if old, err := root.ReadFile(name); err == nil {
			same := bytes.Equal(old, data)
			seal.Zero(old)
			if same {
				return nil
			}
		}
	}
	tmp := filepath.Join(filepath.Dir(name), ".tmp-"+strconv.Itoa(os.Getpid())+"-"+base64.RawURLEncoding.EncodeToString(seal.NewEpoch())+"-"+filepath.Base(name))
	_ = root.Remove(tmp)
	f, err := root.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		_ = root.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = root.Remove(tmp)
		return err
	}
	if fi, err := root.Lstat(name); err == nil && fi.IsDir() {
		if err := root.RemoveAll(name); err != nil {
			return err
		}
	}
	if err := root.Rename(tmp, name); err != nil {
		_ = root.Remove(tmp)
		return err
	}
	return nil
}

// ---- service.sock ----

// secretSource serves the secrets endpoints of service.sock.
type secretSource struct{ d *Daemon }

func (s secretSource) Secret(program, name string) (*svc.SecretValue, error) {
	for _, u := range s.d.secretUses(program) {
		if u.Secret != name || u.As != "api" {
			continue
		}
		if u.version == nil {
			return nil, svc.ErrSecretUnavailable
		}
		values, spec, err := s.d.openSecret(u.version)
		if err != nil {
			return nil, svc.ErrSecretUnavailable
		}
		return &svc.SecretValue{Name: name, From: u.From, Epoch: spec.Epoch, Data: values}, nil
	}
	return nil, svc.ErrNoSecret
}

func (s secretSource) SecretRefs(program string) ([]svc.SecretRef, string, <-chan struct{}) {
	d := s.d
	d.secrets.mu.Lock()
	defer d.secrets.mu.Unlock()
	if d.secrets.ch == nil {
		d.secrets.ch = make(chan struct{})
	}
	var refs []svc.SecretRef
	for _, u := range d.secrets.uses[program] {
		refs = append(refs, svc.SecretRef{Name: u.Secret, From: u.From, As: u.As, State: u.State, Epoch: u.Epoch})
	}
	return refs, strconv.FormatUint(d.secrets.ver, 10), d.secrets.ch
}

// SecretStatuses lists every entry for `warren status`.
func (d *Daemon) SecretStatuses() []SecretStatus {
	fails := d.instanceFailures()
	d.secrets.mu.Lock()
	defer d.secrets.mu.Unlock()
	out := []SecretStatus{}
	for program, list := range d.secrets.uses {
		failed := fails[program]
		for _, u := range list {
			if failed != "" && u.As == "file" && u.version != nil {
				u.State, u.Reason = secretWriteFailed, failed
			}
			out = append(out, u.SecretStatus)
		}
	}
	slices.SortFunc(out, func(a, b SecretStatus) int {
		return strings.Compare(a.Program+"/"+a.Secret, b.Program+"/"+b.Secret)
	})
	return out
}
