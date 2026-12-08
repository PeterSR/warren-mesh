package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/artifact"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
)

type switchRecord struct {
	Old   *supervisor.Seed
	New   supervisor.Seed
	Phase string
}

type InstallOptions struct {
	Mesh, StateDir, RuntimeDir, LibDir, Supervisor, Warren string
	Print                                                  bool
}

type switchDriver struct {
	call   func(context.Context, supervisor.Seed, string, string, bool) error
	health func(context.Context, supervisor.Seed) error
}

func InstallSupervisor(ctx context.Context, opt InstallOptions) error {
	if err := checkLayout(opt.RuntimeDir); err != nil {
		return err
	}
	if err := fsutil.CheckPrivateRuntime(opt.RuntimeDir); err != nil {
		return err
	}
	if err := os.MkdirAll(opt.StateDir, 0700); err != nil {
		return err
	}
	if err := fsutil.CheckPrivateDir(opt.StateDir); err != nil {
		return err
	}
	driver := switchDriver{call: supervisorCommand, health: waitSupervisor}
	return installSupervisor(ctx, opt, driver)
}

func installSupervisor(ctx context.Context, opt InstallOptions, driver switchDriver) error {
	state := opt.StateDir
	lock, err := fsutil.TryLockFile(supervisor.SwitchLockPath(state))
	if err != nil {
		return err
	}
	defer lock.Close()
	path := filepath.Join(state, "supervisor-switch.json")
	input := filepath.Join(state, ".supervisor-install.yaml")
	var rec switchRecord
	switch raw, err := fsutil.ReadSmall(path, 1<<20); {
	case err == nil:
		if opt.Print {
			return errors.New("supervisor switch already open")
		}
		if err := json.Unmarshal(raw, &rec); err != nil {
			return err
		}
	case !errors.Is(err, os.ErrNotExist):
		return err
	default:
		if opt.Supervisor == "" {
			return errors.New("install requires --supervisor")
		}
		candidate, err := binaryAt(opt.Supervisor)
		if err != nil {
			return err
		}
		if opt.LibDir != "" && !opt.Print {
			candidate, err = installBinary(opt, candidate)
			if err != nil {
				return err
			}
		}
		old, err := supervisor.ReadSeed(supervisor.SeedPath(state))
		if err == nil {
			if old.Attempt != nil || old.Settled != nil {
				return errors.New("supervisor switch refused while an attempt is open")
			}
			if old.Mesh != opt.Mesh || old.StateDir != state || old.RuntimeDir != opt.RuntimeDir {
				return errors.New("installed seed uses different mesh or directories")
			}
			if old.Supervisor == candidate && !opt.Print {
				if err := supervisor.WriteSeedInput(input, old); err != nil {
					return err
				}
				defer os.Remove(input)
				if err := driver.call(ctx, old, "install", input, false); err != nil {
					return err
				}
				return driver.health(ctx, old)
			}
			if old.Supervisor.Path == candidate.Path && old.Supervisor.SHA256 != candidate.SHA256 {
				return errors.New("in-place supervisor update is unavailable")
			}
			rec.Old = &old
			rec.New = old
		} else if errors.Is(err, os.ErrNotExist) {
			warren, err := binaryAt(opt.Warren)
			if err != nil {
				return err
			}
			if opt.LibDir != "" && !opt.Print {
				warren, err = installBinary(opt, warren)
				if err != nil {
					return err
				}
			}
			rec.New = supervisor.Seed{Mesh: opt.Mesh, StateDir: state, RuntimeDir: opt.RuntimeDir, LibDir: opt.LibDir, Warren: supervisor.Warren{Current: warren}}
		} else {
			return err
		}
		rec.New.Supervisor = candidate
		rec.New.Token = supervisor.Nonce()
		rec.New.Warren.Launch = ""
		rec.Phase = "uninstall-old"
		// Prove the candidate can run before the old supervisor is touched:
		// verify its hash, then have it build the boot entry without
		// installing anything.
		if err := candidate.Verify(); err != nil {
			return err
		}
		if err := supervisor.WriteSeedInput(input, rec.New); err != nil {
			return err
		}
		if opt.Print {
			defer os.Remove(input)
			return driver.call(ctx, rec.New, "install", input, true)
		}
		if err := driver.call(ctx, rec.New, "install", input, true); err != nil {
			os.Remove(input)
			return fmt.Errorf("candidate supervisor cannot run: %w", err)
		}
		if err := writeSwitch(path, rec); err != nil {
			return err
		}
	}
	if err := rec.New.Validate(); err != nil {
		return err
	}
	if rec.New.Mesh != opt.Mesh || rec.New.StateDir != state || rec.New.RuntimeDir != opt.RuntimeDir {
		return errors.New("switch record has different mesh or directories")
	}
	if rec.Old != nil {
		if err := rec.Old.Validate(); err != nil {
			return err
		}
		if rec.Old.Mesh != rec.New.Mesh || rec.Old.StateDir != state || rec.Old.RuntimeDir != rec.New.RuntimeDir {
			return errors.New("invalid old switch seed")
		}
	}
	if rec.Phase == "uninstall-old" {
		if rec.Old != nil {
			if err := driver.call(ctx, *rec.Old, "uninstall", "", false); err != nil {
				return err
			}
		}
		rec.Phase = "install-candidate"
		if err := writeSwitch(path, rec); err != nil {
			return err
		}
	}
	var candidateErr error
	if rec.Phase == "install-candidate" {
		candidateErr = installAndVerify(ctx, driver, rec.New, input)
		if candidateErr == nil {
			return clearSwitch(path, input)
		}
		if ctx.Err() != nil {
			return candidateErr
		}
		rec.Phase = "restore-old"
		if err := writeSwitch(path, rec); err != nil {
			return errors.Join(candidateErr, err)
		}
	}
	if rec.Phase != "restore-old" {
		return errors.New("invalid switch phase")
	}
	// A candidate that cannot run cannot uninstall itself either. Restore
	// the old supervisor regardless: its install takes supervisor.lock, so a
	// live candidate cannot be doubled, and it rewrites the seed and boot
	// entry. The uninstall failure is reported afterwards.
	uninstallErr := driver.call(ctx, rec.New, "uninstall", "", false)
	if rec.Old != nil {
		if err := installAndVerify(ctx, driver, *rec.Old, input); err != nil {
			return errors.Join(candidateErr, uninstallErr, err)
		}
	} else if uninstallErr != nil {
		return errors.Join(candidateErr, uninstallErr)
	}
	if err := clearSwitch(path, input); err != nil {
		return errors.Join(candidateErr, uninstallErr, err)
	}
	if uninstallErr != nil {
		return errors.Join(candidateErr, fmt.Errorf("candidate could not be uninstalled: %w", uninstallErr),
			errors.New("candidate installation failed; the old supervisor was restored"))
	}
	return errors.Join(candidateErr, errors.New("candidate installation failed and was removed"))
}

// binaryAt hashes the binary name names. A bare name is looked up in PATH,
// but only through absolute entries: one found through ".", an empty entry or
// another relative entry (exec.ErrDot) is refused, since that would install
// whatever binary sits in the directory the command happened to run from. A
// name with a path separator is the caller's explicit choice and is made
// absolute.
func binaryAt(name string) (supervisor.Binary, error) {
	path, err := exec.LookPath(name)
	if errors.Is(err, exec.ErrDot) {
		return supervisor.Binary{}, fmt.Errorf("%s was found through a relative PATH entry (%s): give its absolute path", name, path)
	}
	if err != nil {
		return supervisor.Binary{}, err
	}
	explicit := strings.ContainsRune(name, '/') || strings.ContainsRune(name, filepath.Separator)
	if !explicit && !filepath.IsAbs(path) {
		return supervisor.Binary{}, fmt.Errorf("%s was found through a relative PATH entry (%s): give its absolute path", name, path)
	}
	path, err = filepath.Abs(path)
	if err != nil {
		return supervisor.Binary{}, err
	}
	if err := fsutil.CheckNotScript(path); err != nil {
		return supervisor.Binary{}, err
	}
	sum, err := fsutil.SHA256File(path)
	return supervisor.Binary{Path: path, SHA256: sum}, err
}

func writeSwitch(path string, rec switchRecord) error {
	raw, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	return fsutil.WriteAtomic(path, raw, 0600)
}
func clearSwitch(path, input string) error {
	if err := os.Remove(input); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return fsutil.SyncDir(filepath.Dir(path))
}
func installAndVerify(ctx context.Context, driver switchDriver, s supervisor.Seed, input string) error {
	if err := supervisor.WriteSeedInput(input, s); err != nil {
		return err
	}
	if err := driver.call(ctx, s, "install", input, false); err != nil {
		return err
	}
	return driver.health(ctx, s)
}
func supervisorCommand(ctx context.Context, s supervisor.Seed, verb, input string, print bool) error {
	if err := s.Supervisor.Verify(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	args := []string{verb, "--mesh", s.Mesh}
	if input != "" {
		args = append(args, "--seed", input)
	}
	if print {
		args = append(args, "--print")
	}
	cmd := exec.CommandContext(ctx, s.Supervisor.Path, args...)
	for _, variable := range os.Environ() {
		if !strings.HasPrefix(variable, "WARREN_SEED=") {
			cmd.Env = append(cmd.Env, variable)
		}
	}
	cmd.Env = append(cmd.Env, "WARREN_SEED="+supervisor.SeedPath(s.StateDir))
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	return cmd.Run()
}
func waitSupervisor(ctx context.Context, s supervisor.Seed) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	client := supervisor.NewClient(filepath.Join(s.RuntimeDir, "lifecycle.sock"))
	defer client.Close()
	client.Token = s.Token
	for {
		if live, err := supervisor.ReadSeed(supervisor.SeedPath(s.StateDir)); err == nil && live.Supervisor == s.Supervisor && live.Token == s.Token {
			req, cancel := context.WithTimeout(ctx, time.Second)
			err = client.Do(req, http.MethodGet, "health", nil, nil)
			cancel()
			if err == nil {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("supervisor did not complete the seed-authenticated handshake: %w", ctx.Err())
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// installBinary copies a binary into the shared store and lists it for the
// mesh as the seed's, under the store's lock: a collection by another mesh
// can not remove it between the copy and the listing, and a second install
// waits for the lock instead of failing.
func installBinary(opt InstallOptions, binary supervisor.Binary) (supervisor.Binary, error) {
	if !filepath.IsAbs(opt.LibDir) {
		return supervisor.Binary{}, errors.New("artifact directory must be absolute")
	}
	s := &artifact.Store{Dir: opt.LibDir, Mesh: opt.Mesh, State: opt.StateDir}
	src, err := os.Open(binary.Path)
	if err != nil {
		return supervisor.Binary{}, err
	}
	defer src.Close()
	path, err := s.Put(binary.SHA256, filepath.Base(binary.Path), src, 0)
	if err != nil {
		return supervisor.Binary{}, err
	}
	if err := s.AddRefs(opt.Mesh, "sha256:"+binary.SHA256); err != nil {
		return supervisor.Binary{}, err
	}
	dst := supervisor.Binary{Path: path, SHA256: binary.SHA256}
	return dst, dst.Verify()
}
