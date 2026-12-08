package supervisor

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/grammar"
)

// Boot writes and removes the entry that starts the supervisor at boot or
// login for a mesh (a systemd unit, a launchd plist, a Scheduled Task).
// Install with print true writes nothing and prints what it would install.
type Boot interface {
	Install(context.Context, Seed, bool) error
	Uninstall(context.Context, Seed) error
}

// Commands is a supervisor plugin's command line: `run`, `install` and
// `uninstall` with `--mesh`, as the supervisor contract defines them. A
// plugin fills in its names and version, a Backend that runs processes and
// a Boot that writes the start-at-boot entry, then calls RunCommand.
type Commands struct {
	// Name is the supervisor's name in the handshake, BackendName the
	// backend it reports, Version its software version.
	Name, Version, BackendName string
	// StateBase holds the meshes' state directories; empty means
	// DefaultStateBase.
	StateBase string
	Backend   func(Seed) Backend
	Boot      Boot
}

// RunCommand implements the supervisor's portable command-line contract.
func (c Commands) RunCommand(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New("expected run, install or uninstall")
	}
	action := args[0]
	flags := flag.NewFlagSet(action, flag.ContinueOnError)
	mesh := flags.String("mesh", "", "local mesh name")
	seedFile := flags.String("seed", "", "seed input (install) or seed path (run)")
	print := flags.Bool("print", false, "print the boot entry")
	unmanaged := flags.Bool("unmanaged", false, "connect to a manually started Warren")
	state := flags.String("state-dir", "", "unmanaged state directory")
	runtime := flags.String("runtime-dir", "", "unmanaged runtime directory")
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	if flags.NArg() != 0 || !grammar.MeshName(*mesh) {
		return errors.New("a valid --mesh is required")
	}
	if *unmanaged {
		if action != "run" || !filepath.IsAbs(*state) || !filepath.IsAbs(*runtime) {
			return errors.New("unmanaged run needs absolute state and runtime directories")
		}
		// Without a seed there is no token: Warren is whatever serves
		// supervisor.sock. The runtime directory and its base must be
		// private (a /tmp fallback could be someone else's), and the
		// socket is refused if another user serves it (see NewClient).
		if err := fsutil.MkdirPrivate(*state); err != nil {
			return fmt.Errorf("state directory: %w", err)
		}
		if err := fsutil.CheckPrivateRuntime(*runtime); err != nil {
			return err
		}
		s := Seed{Mesh: *mesh, StateDir: *state, RuntimeDir: *runtime}
		p, err := openPrograms(c.programConfig(s, true))
		if err != nil {
			return err
		}
		defer func() {
			stop, cancel := context.WithTimeout(context.Background(), 25*time.Second)
			defer cancel()
			_ = p.stop(stop)
		}()
		return p.run(ctx)
	}
	path := *seedFile
	if path == "" {
		path = os.Getenv("WARREN_SEED")
	}
	if path == "" {
		base := c.StateBase
		if base == "" {
			var err error
			if base, err = DefaultStateBase(); err != nil {
				return err
			}
		}
		path = SeedPath(filepath.Join(base, *mesh))
	}
	if action == "install" && *seedFile == "" {
		return errors.New("install requires --seed")
	}
	s, err := ReadSeed(path)
	if action == "uninstall" && errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if *mesh != s.Mesh {
		return errors.New("requested mesh differs from seed")
	}
	// The boot entry must point to the exact binary that performs its
	// install. A switch may use the saved old seed for partial cleanup.
	if action != "uninstall" {
		exe, err := os.Executable()
		if err != nil {
			return err
		}
		if err := (Binary{Path: exe, SHA256: s.Supervisor.SHA256}).Verify(); err != nil {
			return err
		}
	}
	switch action {
	case "run":
		if filepath.Clean(path) != SeedPath(s.StateDir) {
			return errors.New("run requires the installed seed")
		}
		return Run(ctx, Config{ProgramConfig: c.programConfig(s, false)})
	case "install":
		if *print {
			return c.Boot.Install(ctx, s, true)
		}
		return c.install(ctx, s)
	case "uninstall":
		return c.uninstall(ctx, s)
	default:
		return fmt.Errorf("unknown supervisor command %q", action)
	}
}

func (c Commands) programConfig(s Seed, unmanaged bool) ProgramConfig {
	return ProgramConfig{Seed: s, Backend: c.Backend(s), Name: c.Name, Version: c.Version, BackendName: c.BackendName, Unmanaged: unmanaged}
}

func (c Commands) install(ctx context.Context, seed Seed) error {
	if err := seed.Warren.Current.Verify(); err != nil {
		return err
	}
	if err := seed.Supervisor.Verify(); err != nil {
		return err
	}
	if err := os.MkdirAll(seed.StateDir, 0o700); err != nil {
		return err
	}
	if err := fsutil.CheckPrivateDir(seed.StateDir); err != nil {
		return err
	}
	live, err := ReadSeed(SeedPath(seed.StateDir))
	if err == nil && live.Supervisor == seed.Supervisor && live.Token == seed.Token {
		// Idempotent retry preserves in-flight decisions and launch nonces.
		return c.Boot.Install(ctx, live, false)
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	lock, err := fsutil.TryLockFile(filepath.Join(seed.StateDir, "supervisor.lock"))
	if err != nil {
		return err
	}
	err = WriteSeed(seed)
	err = errors.Join(err, lock.Close())
	if err != nil {
		return err
	}
	return c.Boot.Install(ctx, seed, false)
}

func (c Commands) uninstall(ctx context.Context, s Seed) error {
	if err := c.Boot.Uninstall(ctx, s); err != nil {
		return err
	}
	lock, err := waitLockFile(ctx, filepath.Join(s.StateDir, "supervisor.lock"))
	if err != nil {
		return err
	}
	defer lock.Close()
	live, err := ReadSeed(SeedPath(s.StateDir))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	if (Binary{Path: exe, SHA256: live.Supervisor.SHA256}).Verify() != nil {
		// The candidate never installed its seed. Its boot entry was still
		// removed above.
		return nil
	}
	p, err := openPrograms(c.programConfig(live, false))
	if err != nil {
		return err
	}
	var launches []Launch
	if live.Warren.Launch != "" {
		launches = append(launches, coreLaunch(live, live.Warren.Current, live.Warren.Launch, nil))
	}
	if a := live.Attempt; a != nil && (a.Launched || a.Phase == PhaseRollback) {
		launches = append(launches, coreLaunch(live, a.New, a.Nonce, nil))
	}
	for _, l := range launches {
		if err := p.cfg.Backend.Stop(ctx, l, 20*time.Second); err != nil {
			return err
		}
	}
	return p.stop(ctx)
}
