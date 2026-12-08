package daemon

import (
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/warren-mesh/warren-mesh/internal/keyeddirs"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
)

// A Program's persistent state directory, <state>/programs/<program>, is the
// WARREN_PROGRAM_STATE_DIR the supervisor hands it. The reconciler makes it
// before the supervisor can start the Program and checks it on every full
// pass; it goes only when this node commits a delete of the Program, and
// then not before every instance that ran with it has ended (keyeddirs).

// stateDirs is the programs/ directory of the mesh's state directory.
func (d *Daemon) stateDirs() *keyeddirs.Set {
	return keyeddirs.New(supervisor.ProgramStateDir(d.cfg.StateDir, ""))
}

// holdsState reports whether a Program of the name gets a state directory:
// Programs only, not ExternalPrograms (no supervisor tells them the path),
// and not Warren itself.
func holdsState(p *program) bool { return !p.External && p.Name != "warren" }

// ensureStateDir makes the state directory of a Program and checks that it is
// private to this user. A directory of ours with a loose mode is repaired to
// 0700; a symlink, a foreign owner or anything else is left alone and the
// Program is not started. recMu held.
func (d *Daemon) ensureStateDir(name string) error {
	set := d.stateDirs()
	d.stateMu.Lock()
	defer d.stateMu.Unlock()
	dir := set.Path(name)
	for _, p := range []string{set.Root(), dir} {
		if err := ensurePrivateDir(p); err != nil {
			d.log.Warn("program state directory", "program", name, "path", p, "err", err)
			return fmt.Errorf("state directory %s is not private to the user", dir)
		}
	}
	return nil
}

func ensurePrivateDir(path string) error {
	err := fsutil.MkdirPrivate(path)
	if err == nil {
		return nil
	}
	fi, lerr := os.Lstat(path)
	if lerr != nil || !fi.IsDir() {
		return err
	}
	if uid, ok := fsutil.OwnerUID(fi); ok && uid != os.Geteuid() {
		return err
	}
	if terr := fsutil.TightenDir(path); terr != nil {
		return terr
	}
	return fsutil.CheckPrivateDir(path)
}

// stateHolder names one instance of a program: the program, the instance id
// and its launch nonce, so a re-added Program that reuses an instance id is
// not mistaken for the old one.
func stateHolder(program, instance, launch string) string {
	return program + "/" + instance + "/" + launch
}

// stateHolders are the instances of the program known to be alive.
func (d *Daemon) stateHolders(program string) []string {
	d.instanceMu.Lock()
	defer d.instanceMu.Unlock()
	var out []string
	for instance, launch := range d.instanceLaunch[program] {
		out = append(out, stateHolder(program, instance, launch))
	}
	return out
}

// retireDeleted retires the state directory of every Program this node
// deleted since the last pass: it walks the generations in (delGen, gen] for
// tombstones of Program objects. A name with a Program committed or staged
// again keeps its directory. A database rollback moves gen back below
// delGen, which retires nothing. A generation it cannot read leaves delGen
// where it was, so the next pass tries again. Nothing is scanned before the
// first status report after a start (the holders are not known yet), and
// delGen stays, so that pass finds the delete. recMu held.
func (d *Daemon) retireDeleted(gen uint64) {
	// Until the first status report the instances alive are not known, and a
	// directory retired now would have no holders: it waits, delGen stays.
	d.instanceMu.Lock()
	swept := d.stateSwept
	d.instanceMu.Unlock()
	if !swept {
		return
	}
	d.stateMu.Lock()
	from := d.delGen
	if gen < from {
		d.delGen = gen
	}
	d.stateMu.Unlock()
	if gen <= from {
		return
	}
	names := map[string]bool{}
	st := d.node.Store()
	for g := from + 1; g <= gen; g++ {
		generation, err := st.Generation(g)
		if errors.Is(err, store.ErrNotFound) {
			continue
		}
		if err != nil {
			d.log.Debug("read generation for program state", "gen", g, "err", err)
			return
		}
		for _, c := range generation.Changes {
			id, err := object.ParseKey(c.Key)
			if err != nil || id.Kind != object.KindProgram || id.Scope != d.node.Self() || c.After == "" {
				continue
			}
			v, err := st.Blob(c.After)
			if errors.Is(err, store.ErrNotFound) {
				// A version since replaced and collected: not the tombstone
				// that stands, which a later generation lists.
				continue
			}
			if err != nil {
				d.log.Debug("read change for program state", "gen", g, "key", c.Key, "err", err)
				return
			}
			if v.Deleted {
				names[id.Name] = true
			}
		}
	}
	if len(names) > 0 {
		ps, err := d.programSet()
		if err != nil {
			d.log.Debug("program set for program state", "err", err)
			return
		}
		for name := range names {
			have, err := ps.has(name)
			if err != nil {
				d.log.Debug("program set for program state", "err", err)
				return
			}
			if have || !keyeddirs.ValidName(name) {
				continue
			}
			live := d.stateHolders(name) // before stateMu: sweepStateDirs takes the two in the other order
			d.stateMu.Lock()
			err = d.stateDirs().Retire(name, live)
			d.stateMu.Unlock()
			if err != nil {
				d.log.Warn("retire program state directory", "program", name, "err", err)
			}
		}
	}
	d.stateMu.Lock()
	if d.delGen == from {
		d.delGen = gen
	}
	d.stateMu.Unlock()
	if len(names) > 0 {
		// A Program with no instance running loses its directory now, not at
		// the next report that ends an instance.
		d.instanceMu.Lock()
		d.sweepStateDirs()
		d.instanceMu.Unlock()
	}
}

// sweepStateDirs deletes retired state directories none of whose instances
// still run. instanceMu held: it reads the known instances.
func (d *Daemon) sweepStateDirs() {
	var wanted func(string) bool
	if ps, err := d.programSet(); err == nil {
		wanted = func(name string) bool {
			have, err := ps.has(name)
			return have || err != nil
		}
	} else {
		wanted = func(string) bool { return true }
	}
	running := func(holder string) bool {
		parts := strings.SplitN(holder, "/", 3)
		return len(parts) == 3 && d.instanceLaunch[parts[0]][parts[1]] == parts[2]
	}
	d.stateMu.Lock()
	defer d.stateMu.Unlock()
	if err := d.stateDirs().Sweep(running, wanted); err != nil {
		d.log.Debug("sweep program state directories", "err", err)
	}
}
