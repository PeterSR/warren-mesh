// Package supervisor implements the portable parts of Warren's supervisor
// contract. Plugins supply process and boot-entry implementations.
package supervisor

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/grammar"
	"go.yaml.in/yaml/v3"
)

// Prefix is the path prefix of every route of the contract, on both
// supervisor.sock and lifecycle.sock.
const Prefix = "/v1/supervisor/"

// Contract is the supervisor contract version this package speaks. Warren
// refuses a handshake with any other.
const Contract = 2

// The phases of a self-update attempt, in the order they normally pass, and
// the two recovery phases. The seed records the current phase durably
// before the supervisor acts on it.
const (
	PhaseIntent    = "intent"
	PhaseChecked   = "checked"
	PhaseMigrating = "migration-may-have-run"
	PhaseReady     = "ready"
	PhaseProbation = "probation"
	PhaseRecovery  = "recovery"
	PhaseRollback  = "rollback"
)

// Binary is an executable by absolute path and the hex SHA-256 of its
// contents. A supervisor starts a binary only after Verify.
type Binary struct {
	Path   string `yaml:"path" json:"path"`
	SHA256 string `yaml:"sha256" json:"sha256"`
}

// Validate checks the form: an absolute path and a lowercase hex SHA-256.
func (b Binary) Validate() error {
	if !filepath.IsAbs(b.Path) || !lowerHex(b.SHA256, 64) {
		return errors.New("expected an absolute binary path and a SHA-256")
	}
	return nil
}

// Verify checks the form and that the file is a regular file whose
// contents hash to SHA256.
func (b Binary) Verify() error {
	if err := b.Validate(); err != nil {
		return err
	}
	info, err := os.Stat(b.Path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("binary is not a regular file: %s", b.Path)
	}
	sum, err := fsutil.SHA256File(b.Path)
	if err != nil {
		return err
	}
	if sum != b.SHA256 {
		return fmt.Errorf("binary hash mismatch: %s", b.Path)
	}
	return nil
}

// Warren is the seed's record of Warren's own binaries: the current one,
// the previous one (for rollback), the current launch nonce and, after a
// manual rollback, the schema the database was restored to.
type Warren struct {
	Current  Binary `yaml:"current"`
	Previous Binary `yaml:"previous,omitempty"`
	// Launch is recorded before starting the process. It also identifies the
	// current process after seed promotion.
	Launch string `yaml:"launch,omitempty"`
	Schema int    `yaml:"schema,omitempty"`
}

// Attempt is a self-update or manual rollback in progress: the Distribution
// digest, the old and new binaries with their launch nonces, the generation
// before it, the phase, the pinned snapshot and the deadlines the
// supervisor enforces on its own clock.
type Attempt struct {
	Digest          string    `yaml:"digest" json:"digest"`
	Old             Binary    `yaml:"old" json:"old"`
	OldNonce        string    `yaml:"oldNonce,omitempty" json:"oldNonce,omitempty"`
	New             Binary    `yaml:"new" json:"new"`
	Nonce           string    `yaml:"nonce" json:"nonce"`
	PreGen          uint64    `yaml:"preGen" json:"preGen"`
	Phase           string    `yaml:"phase" json:"phase"`
	Snapshot        string    `yaml:"snapshot,omitempty" json:"snapshot,omitempty"`
	ReadyDeadline   time.Time `yaml:"readyDeadline,omitempty" json:"readyDeadline,omitempty"`
	ConfirmDeadline time.Time `yaml:"confirmDeadline,omitempty" json:"confirmDeadline,omitempty"`
	ReadyAt         time.Time `yaml:"readyAt,omitempty" json:"readyAt,omitempty"`
	Confirmed       bool      `yaml:"confirmed,omitempty" json:"confirmed,omitempty"`
	Launched        bool      `yaml:"launched,omitempty" json:"launched,omitempty"`
	CheckedAt       time.Time `yaml:"checkedAt,omitempty" json:"checkedAt,omitempty"`
	Previous        bool      `yaml:"previous,omitempty" json:"previous,omitempty"`
	Schema          int       `yaml:"schema,omitempty" json:"schema,omitempty"`
}

// Seed is seed.yaml, the supervisor's durable state for one mesh: where
// the mesh lives, the token Warren checks at the handshake, the binaries of
// the supervisor and of Warren, and any open attempt. Only the supervisor
// writes it, atomically, before acting on a change.
type Seed struct {
	Mesh       string   `yaml:"mesh"`
	StateDir   string   `yaml:"stateDir"`
	RuntimeDir string   `yaml:"runtimeDir"`
	LibDir     string   `yaml:"libDir,omitempty"`
	LogLevel   string   `yaml:"logLevel,omitempty"`
	Token      string   `yaml:"token"`
	Supervisor Binary   `yaml:"supervisor"`
	Warren     Warren   `yaml:"warren"`
	Attempt    *Attempt `yaml:"attempt,omitempty"`
	Settled    *Event   `yaml:"settled,omitempty"`
}

// SeedPath is the path of seed.yaml in a mesh's state directory.
func SeedPath(state string) string { return filepath.Join(state, "seed.yaml") }

// SwitchLockPath serializes a local supervisor switch with attempt creation.
func SwitchLockPath(state string) string { return filepath.Join(state, "supervisor-switch.lock") }

// maxSeedFile bounds a seed file: it is a small document, and a file past
// this is not one.
const maxSeedFile = 1 << 20

// ReadSeed reads and validates a seed file.
func ReadSeed(path string) (Seed, error) {
	var seed Seed
	raw, err := fsutil.ReadSmallFollow(path, maxSeedFile)
	if err != nil {
		return seed, err
	}
	if err = yaml.Unmarshal(raw, &seed); err != nil {
		return seed, err
	}
	return seed, seed.Validate()
}

// WriteSeed is for supervisors. Install receives a separate seed input file.
func WriteSeed(seed Seed) error {
	if err := seed.Validate(); err != nil {
		return err
	}
	return WriteSeedInput(SeedPath(seed.StateDir), seed)
}

// WriteSeedInput writes the input passed to install, or a switch record's
// private copy of that input.
func WriteSeedInput(path string, seed Seed) error {
	raw, err := yaml.Marshal(seed)
	if err != nil {
		return err
	}
	return fsutil.WriteAtomic(path, raw, 0o600)
}

// Validate checks the seed's fields and that an attempt's phase, launch
// nonces, snapshot and deadlines agree with each other.
func (s Seed) Validate() error {
	if !grammar.MeshName(s.Mesh) || !filepath.IsAbs(s.StateDir) || !filepath.IsAbs(s.RuntimeDir) || (s.LibDir != "" && !filepath.IsAbs(s.LibDir)) || !ValidNonce(s.Token) {
		return errors.New("invalid seed mesh, directory or token")
	}
	if err := s.Supervisor.Validate(); err != nil {
		return err
	}
	if err := s.Warren.Current.Validate(); err != nil {
		return err
	}
	if s.Warren.Previous != (Binary{}) {
		if err := s.Warren.Previous.Validate(); err != nil {
			return err
		}
	}
	if s.Warren.Launch != "" && !ValidNonce(s.Warren.Launch) {
		return errors.New("invalid Warren launch nonce")
	}
	if s.Warren.Schema < 0 {
		return errors.New("invalid rollback schema")
	}
	if a := s.Attempt; a != nil {
		if s.Settled != nil || !ValidNonce(a.Nonce) || !ValidNonce(a.OldNonce) ||
			!ValidDigest(a.Digest) || a.Old != s.Warren.Current || a.New.Validate() != nil {
			return errors.New("invalid attempt identity")
		}
		if a.Snapshot != "" && !ValidSnapshot(a.Snapshot) {
			return errors.New("invalid snapshot")
		}
		if a.Phase != PhaseRecovery && a.OldNonce != s.Warren.Launch {
			return errors.New("attempt predecessor mismatch")
		}
		switch a.Phase {
		case PhaseIntent:
			if a.Launched || a.Snapshot != "" {
				return errors.New("unchecked attempt has launch or snapshot")
			}
		case PhaseChecked, PhaseMigrating, PhaseReady, PhaseProbation:
			if a.CheckedAt.IsZero() || !a.ReadyDeadline.After(a.CheckedAt) {
				return errors.New("missing or invalid ready deadline")
			}
			if a.Phase != PhaseChecked && (!a.Launched || a.Snapshot == "") {
				return errors.New("missing candidate launch or snapshot")
			}
			if (a.Phase == PhaseReady || a.Phase == PhaseProbation) &&
				(a.ReadyAt.IsZero() || !a.ConfirmDeadline.After(a.ReadyAt)) {
				return errors.New("missing or invalid confirmation deadline")
			}
		case PhaseRecovery:
			if a.OldNonce == s.Warren.Launch {
				return errors.New("recovery needs its own predecessor launch nonce")
			}
		case PhaseRollback:
			if a.Schema <= 0 || a.Snapshot == "" {
				return errors.New("manual rollback needs a snapshot and schema")
			}
		default:
			return errors.New("invalid attempt phase")
		}
	}
	return nil
}

// Nonce is a fresh random 64-character hex nonce, for tokens and launch
// identities.
func Nonce() string {
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b[:])
}

// ValidNonce reports whether s has the form of a Nonce.
func ValidNonce(s string) bool { return lowerHex(s, 64) }

// ValidSnapshot reports whether s is a snapshot id (16 lowercase hex).
func ValidSnapshot(s string) bool { return lowerHex(s, 16) }

// ValidDigest reports whether s is `sha256:` and 64 lowercase hex.
func ValidDigest(s string) bool { return strings.HasPrefix(s, "sha256:") && lowerHex(s[7:], 64) }
func lowerHex(s string, n int) bool {
	if len(s) != n || strings.ToLower(s) != s {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}

// Authorized compares a presented secret with the expected one in constant
// time; an empty expected value authorizes nothing.
func Authorized(want, got string) bool {
	return want != "" && subtle.ConstantTimeCompare([]byte(want), []byte(got)) == 1
}

// ValidInstance reports whether s is an instance id: `i` and a positive
// decimal number without leading zeros.
func ValidInstance(s string) bool {
	n, err := strconv.ParseUint(strings.TrimPrefix(s, "i"), 10, 64)
	return err == nil && n > 0 && s == "i"+strconv.FormatUint(n, 10)
}

// Handshake is the body of POST /v1/supervisor/handshake.
type Handshake struct {
	Name     string   `json:"name"`
	Version  string   `json:"version"`
	Contract int      `json:"contract"`
	Backend  string   `json:"backend"`
	Features []string `json:"features"`
	Token    string   `json:"token,omitempty"`
}

// Hello is Warren's answer to the handshake: its mesh and launch nonce, and
// whether the session is an independent supervisor's rather than the
// seed's.
type Hello struct {
	Independent bool   `json:"independent,omitempty"`
	Launch      string `json:"launch"`
	Mesh        string `json:"mesh"`
	Contract    int    `json:"contract"`
}

// Replace is a Program's replace policy: when a new instance counts as
// ready, and how long the old one may finish its streams.
type Replace struct {
	Ready string `json:"ready,omitempty"`
	Grace string `json:"grace,omitempty"`
}

// Secret is one entry of a Program's secrets, as far as the supervisor
// needs it (how it is delivered and what a change does).
type Secret struct {
	Name     string `json:"name"`
	From     string `json:"from"`
	As       string `json:"as"`
	OnChange string `json:"onChange,omitempty"`
}

// ProgramSpec is the part of a Program object's spec a supervisor acts on.
type ProgramSpec struct {
	Path        string            `json:"path,omitempty"`
	Artifact    string            `json:"artifact,omitempty"`
	Args        []string          `json:"args,omitempty"`
	Env         map[string]string `json:"env,omitempty"`
	Workdir     string            `json:"workdir,omitempty"`
	Restart     string            `json:"restart,omitempty"`
	StopTimeout string            `json:"stopTimeout,omitempty"`
	Replace     *Replace          `json:"replace,omitempty"`
	Enabled     *bool             `json:"enabled,omitempty"`
	Secrets     []Secret          `json:"secrets,omitempty"`
}

// Program is one entry of the desired set: the Program's name and spec,
// the digest that identifies this version of it (spec, resolved binary,
// secret epochs) and the verified binary to run.
type Program struct {
	Name   string      `json:"name"`
	Spec   ProgramSpec `json:"spec"`
	Digest string      `json:"digest"`
	Binary Binary      `json:"binary"`
	Serial bool        `json:"serial,omitempty"`
	// SecretEnv holds the values of the Program's `as: env` secrets. They
	// are set in the process environment on top of Spec.Env and must never
	// be written to disk or logged. Digest covers which epochs they are, not
	// the values.
	SecretEnv map[string]string `json:"secretEnv,omitempty"`
}

// Desired is the set of Programs Warren wants running
// (GET /v1/supervisor/desired).
type Desired struct {
	Programs []Program `json:"programs"`
}

// The states a supervisor reports. An instance (a Status with Instance
// set) is starting, running, stopping or ended; failed is also used for an
// instance the supervisor cannot inspect and has not reported before. A
// Status without an instance describes the program as a whole: starting
// (nothing launched yet), stopped (disabled) or failed (its last instance
// exited and it is not restarted yet, or a backend error).
const (
	StateStarting = "starting"
	StateRunning  = "running"
	// StateStopping is an instance whose stop is in progress: its process
	// may still run, and its instance directory stays.
	StateStopping = "stopping"
	// StateEnded is an instance whose process is gone and whose stop, if
	// one was started, has completed. LastExit is how it ended, when the
	// supervisor knows. The supervisor reports an ended instance until
	// Warren has accepted a report that carries it (a 204), also across its
	// own restarts. Warren removes an instance directory on this state and
	// only on it: an instance merely missing from a report keeps its
	// directory.
	StateEnded   = "ended"
	StateStopped = "stopped"
	StateFailed  = "failed"
)

// Exit is how a process ended: an exit code or a signal, and when. Reason
// is set when the supervisor ended the process for a cause of its own, in
// words for the operator, or when it has no status to give: a launch of
// this supervisor that never started or vanished without one (a failed
// start, which counts toward the restart backoff), or an adopted process
// that exited unwatched (ExitUnknownReason, which does not).
type Exit struct {
	Code   *int      `json:"code,omitempty"`
	Signal string    `json:"signal,omitempty"`
	At     time.Time `json:"at"`
	Reason string    `json:"reason,omitempty"`
}

// Status is one instance as the supervisor reports it to Warren.
type Status struct {
	ID       string    `json:"program"`
	Instance string    `json:"instance,omitempty"`
	Launch   string    `json:"launch,omitempty"`
	State    string    `json:"state"`
	PID      int       `json:"pid,omitempty"`
	Since    time.Time `json:"since,omitzero"`
	Restarts int       `json:"restarts,omitempty"`
	Spec     string    `json:"digest,omitempty"`
	LastExit *Exit     `json:"lastExit,omitempty"`
	Current  bool      `json:"current,omitempty"`
	// Problem is Warren's refusal of this instance's registration, if any.
	Problem string `json:"problem,omitempty"`
	// Error is why the supervisor could not supervise this program on its
	// last pass (a backend error). It is set on each of the program's
	// entries: its instances with their last reported status, or, before
	// any was reported, one failed entry. The supervisor goes on with the
	// other programs and tries this one again on its next pass.
	Error string `json:"error,omitempty"`
}

// MaxReportEntries is the most entries Warren accepts in one report; it
// refuses a longer one. The SDK sends the live entries and as many ended ones
// as fit, and the rest in later reports.
const MaxReportEntries = 4096

// StatusReport is the body of PUT /v1/supervisor/status: every instance
// the supervisor launched that has not ended, the ended ones Warren has not
// yet accepted, and an entry without an instance for a program that has
// none.
type StatusReport struct {
	Instances []Status `json:"instances"`
}

// Launch is the durable identity of a process. Backends must be able to
// inspect it after restart, including after Start returns an error.
type Launch struct {
	Binary                         Binary
	Mesh, Program, Instance, Nonce string
	Args                           []string
	Env                            map[string]string
	Dir, Log                       string
	// SecretEnv is Program.SecretEnv. It is not part of the durable
	// identity: it is never marshalled, so a backend that saves its launches
	// does not save it.
	SecretEnv map[string]string `json:"-"`
}

// Environment is the process environment of the launch: Env, the secret
// values on top of it (never overriding Env or any WARREN_ variable), and
// WARREN_MESH and WARREN_LAUNCH, which identify the process for adoption.
func (l Launch) Environment() map[string]string {
	env := maps.Clone(l.Env)
	if env == nil {
		env = map[string]string{}
	}
	for key := range env {
		if strings.EqualFold(key, "WARREN_MESH") || strings.EqualFold(key, "WARREN_LAUNCH") {
			delete(env, key)
		}
	}
	for key, value := range l.SecretEnv {
		if _, taken := env[key]; !taken && !strings.HasPrefix(strings.ToUpper(key), "WARREN_") {
			env[key] = value
		}
	}
	env["WARREN_MESH"] = l.Mesh
	env["WARREN_LAUNCH"] = l.Nonce
	return env
}

// Process is what a backend found for a Launch: running with its pid and
// start time, or ended with its exit.
type Process struct {
	PID     int
	Running bool
	Since   time.Time
	Exit    *Exit
}

// Backend owns process identity, groups and adoption. Inspect returns a
// running process only when it matches the full Launch identity. An identity
// mismatch that cannot safely be cleaned up is an error, never a live match.
// A process that is the launch's own (its identity and launch nonce match)
// but runs an image other than the launch's binary is an Inspect error
// wrapping ErrImageMismatch, and Stop ends it: the binary changed between
// the launch's check and its exec, so the process is not the program, yet
// it is Warren's to end. So is a process that is provably the launch's own
// (its pid and start time match the launch's record, or its unit is the
// launch's) but whose environment or executable cannot be read, as for a
// process that is not dumpable: Inspect returns an error wrapping
// ErrUnverifiable, and Stop ends it. Backends are called from more than one
// goroutine at a time, never for the same launch.
type Backend interface {
	Start(context.Context, Launch) error
	Inspect(context.Context, Launch) (Process, error)
	Stop(context.Context, Launch, time.Duration) error
}

// ExitUnknownReason is the Reason of an Exit whose status nobody recorded:
// the process exited while no supervisor watched it (it was adopted after
// a supervisor restart and was already gone). It has neither a code nor a
// signal. A restart policy that restarts on failure restarts it, as a
// clean exit cannot be proven, but it does not count as a known crash.
const ExitUnknownReason = "exit status unknown: the process exited while the supervisor was away"

// ImageMismatchReason is the reason a program's process at path was ended
// for running another image than its binary.
func ImageMismatchReason(path string) string {
	return "the program ran an executable other than the one Warren checked by hash: it exec'd another binary, " +
		"as a wrapper such as sh -c, env or nice does. Point path at the real executable: " + path
}

// ErrImageMismatch is wrapped by a Backend's Inspect error for a launch's own
// process that runs an image other than the launch's binary.
var ErrImageMismatch = errors.New("executable hash mismatch")

// UnverifiableReason is the reason a program's process at path was ended
// because its executable could not be checked.
func UnverifiableReason(path string) string {
	return "the program made its process unreadable to Warren (it is not dumpable: it called prctl(PR_SET_DUMPABLE, 0), " +
		"or is a setuid or file-capability binary), so Warren cannot confirm that it runs the executable it checked by hash: " + path
}

// ErrUnverifiable is wrapped by a Backend's Inspect error for a launch's own
// process whose environment or executable cannot be read, so it cannot be
// confirmed to run the launch's binary. The Process returned with it carries
// the pid for Stop.
var ErrUnverifiable = errors.New("process environment or executable unreadable")

// Event is a phase change of an attempt that Warren reports on
// lifecycle.sock, or that the seed keeps as the settled outcome.
type Event struct {
	Intent   *Intent `json:"intent,omitempty"`
	Digest   string  `json:"digest"`
	Phase    string  `json:"phase"`
	Snapshot string  `json:"snapshot,omitempty"`
}

// Intent is Warren's request to start a self-update: the Distribution
// digest, the candidate binary and the generation before it.
type Intent struct {
	Digest string `json:"digest"`
	Binary Binary `json:"binary"`
	PreGen uint64 `json:"preGen"`
}

// Rollback is the operator's manual rollback request: a snapshot (the
// newest when empty) and whether to start the previous binary.
type Rollback struct {
	Snapshot string `json:"snapshot,omitempty"`
	Previous bool   `json:"previous,omitempty"`
}

// InstanceRequest registers an instance of a Program with Warren
// (POST /v1/supervisor/instance).
type InstanceRequest struct {
	Program  string `json:"program"`
	Instance string `json:"instance"`
	Launch   string `json:"launch"`
	Current  bool   `json:"current,omitempty"`
}
