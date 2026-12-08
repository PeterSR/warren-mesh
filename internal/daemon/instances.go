package daemon

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/svc"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/grammar"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/platform"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
)

func (d *Daemon) registerInstance(req supervisor.InstanceRequest, mode string) (bool, error) {
	dir := filepath.Join(d.programDir(req.Program), req.Instance)
	socket := filepath.Join(dir, "in.sock")
	if len(socket) > platform.MaxSunPath {
		return false, errors.New("instance socket path is too long")
	}
	// The directory is made under the lock, so the sweep of the first
	// status report never takes one that is being registered.
	d.instanceMu.Lock()
	defer d.instanceMu.Unlock()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return false, err
	}
	if err := fsutil.CheckPrivateDir(dir); err != nil {
		return false, err
	}
	if nonce := d.instanceLaunch[req.Program][req.Instance]; nonce != "" && nonce != req.Launch {
		return false, errors.New("instance is already registered to another launch")
	}
	d.knowInstance(req.Program, req.Instance, req.Launch)
	if !d.instanceLive[req.Program][req.Instance] {
		if d.instancePending == nil {
			d.instancePending = map[string]bool{}
		}
		d.instancePending[req.Program+"/"+req.Instance] = true
	}
	// Secrets are in place before the process starts. This runs on every
	// supervisor tick, so it only writes when the deliveries changed. A
	// failure here must not stop supervision of this or any other
	// program: log it and leave the instance without secrets/.
	if err := d.writeInstanceSecrets(req.Program, req.Instance, true); err != nil {
		d.log.Warn("write instance secrets", "program", req.Program, "instance", req.Instance, "err", err)
	}
	id := d.serviceForProgram(req.Program)
	present := id != "" && d.svc.RegisterInstance(id, req.Instance, req.Current, mode == "" || mode == "presence")
	if mode == "socket" {
		if stat, err := os.Lstat(socket); err == nil && stat.Mode()&os.ModeSocket != 0 {
			ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
			conn, err := fsutil.DialUnix(ctx, nil, socket)
			cancel()
			if err == nil {
				_ = conn.Close()
				return true, nil
			}
		}
		return false, nil
	}
	return present, nil
}

func (d *Daemon) serviceForProgram(program string) string {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, role := range d.programs[program].Roles {
		if id, ok := strings.CutPrefix(role, "service:"); ok {
			return id
		}
	}
	return ""
}

// instanceStatus takes a supervisor status report. Warren owns every
// instance directory (`programs/<program>/i<n>/`, with its secrets/), and
// this is where one goes while Warren runs: an instance the report says
// has ended is forgotten and its directory removed. Every other instance
// in the report is known from now on, registered or not, and keeps its
// directory, and so does an instance missing from the report: a missing
// instance may be one whose stop is in progress under a supervisor that
// restarted, or a report of a supervisor that does not say. The first
// report after Warren starts also sweeps the directories of instances a
// previous run left (sweepInstances).
func (d *Daemon) instanceStatus(report []supervisor.Status) {
	d.instanceMu.Lock()
	defer d.instanceMu.Unlock()
	seen := map[string]map[string]bool{}
	live := map[string]map[string]bool{}
	sweepState := !d.stateSwept
	for _, st := range report {
		if live[st.ID] == nil {
			live[st.ID] = map[string]bool{}
		}
		if st.Instance == "" {
			continue
		}
		if st.State == supervisor.StateEnded {
			d.endInstance(st.ID, st.Instance, st.Launch)
			sweepState = true
			continue
		}
		live[st.ID][st.Instance] = true
		delete(d.instancePending, st.ID+"/"+st.Instance)
		if seen[st.ID] == nil {
			seen[st.ID] = map[string]bool{}
		}
		seen[st.ID][st.Instance] = true
		d.knowInstance(st.ID, st.Instance, st.Launch)
	}
	if d.instanceLive == nil {
		d.instanceLive = map[string]map[string]bool{}
	}
	for program, ids := range live {
		d.instanceLive[program] = ids
	}
	if !d.instancesSwept && d.programsKnown() {
		d.instancesSwept = true
		d.sweepInstances(seen)
	}
	if sweepState {
		// At the first report after a start, and whenever an instance ended:
		// a retired state directory may have lost its last holder.
		d.stateSwept = true
		d.sweepStateDirs()
	}
	d.statusChanged()
}

// knowInstance records an instance of a program as known: registered, or
// reported and not ended. Called with instanceMu held.
func (d *Daemon) knowInstance(program, instance, launch string) {
	if d.instanceLaunch == nil {
		d.instanceLaunch = map[string]map[string]string{}
	}
	if d.instanceLaunch[program] == nil {
		d.instanceLaunch[program] = map[string]string{}
	}
	if d.instanceLaunch[program][instance] == "" {
		d.instanceLaunch[program][instance] = launch
	}
}

// endInstance forgets an instance the supervisor reported ended and removes
// its directory. An ended report of another launch than the one registered
// for the instance is not this instance's. Called with instanceMu held.
func (d *Daemon) endInstance(program, instance, launch string) {
	if known := d.instanceLaunch[program][instance]; known != "" && known != launch {
		delete(d.instancePending, program+"/"+instance)
		d.log.Warn("ignore ended instance of another launch: its directory stays until Warren restarts",
			"program", program, "instance", instance, "registered", known, "reported", launch)
		return
	}
	delete(d.instanceLaunch[program], instance)
	if len(d.instanceLaunch[program]) == 0 {
		delete(d.instanceLaunch, program)
	}
	if id := d.serviceForProgram(program); id != "" {
		d.svc.ForgetInstance(id, instance)
	}
	delete(d.instancePending, program+"/"+instance)
	d.removeInstanceDir(program, instance)
}

// removeInstanceDir removes an instance directory and forgets its secret
// writes. The secret files lock keeps a secrets/ write from racing the
// removal.
func (d *Daemon) removeInstanceDir(program, instance string) {
	if !grammar.Label(program) || !supervisor.ValidInstance(instance) {
		return
	}
	d.secrets.files.Lock()
	defer d.secrets.files.Unlock()
	_ = os.RemoveAll(filepath.Join(d.programDir(program), instance))
	delete(d.secrets.written, program+"/"+instance)
	delete(d.secrets.failed, instanceKey{program, instance})
}

// programsKnown reports whether a reconcile pass has read the programs.
func (d *Daemon) programsKnown() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.programsRead
}

// knownInstances reports whether any instance of the program is known.
func (d *Daemon) knownInstances(program string) bool {
	d.instanceMu.Lock()
	defer d.instanceMu.Unlock()
	return len(d.instanceLaunch[program]) > 0
}

// sweepInstances removes the instance directories (with their secrets/)
// that are neither in the supervisor's first status report nor registered:
// instances that ended while Warren was not running, which no supervisor
// will report again. Instance names are never used again, and under the
// /tmp fallback the secret files would otherwise stay on disk. Warren's own
// directory and the one instance directory of an ExternalProgram, which
// Warren makes and no supervisor reports, are left alone. Called with
// instanceMu held, once the reconciler has read the programs.
func (d *Daemon) sweepInstances(seen map[string]map[string]bool) {
	root := filepath.Join(d.cfg.RuntimeDir, "programs")
	programs, _ := os.ReadDir(root)
	d.mu.Lock()
	external := map[string]bool{}
	for name, p := range d.programs {
		external[name] = p.External
	}
	d.mu.Unlock()
	for _, p := range programs {
		if !p.IsDir() || p.Name() == "warren" {
			continue
		}
		ents, _ := os.ReadDir(filepath.Join(root, p.Name()))
		for _, e := range ents {
			instance := e.Name()
			if !e.IsDir() || !supervisor.ValidInstance(instance) || seen[p.Name()][instance] || d.instanceLaunch[p.Name()][instance] != "" ||
				(external[p.Name()] && instance == svc.Instance) {
				continue
			}
			d.removeInstanceDir(p.Name(), instance)
		}
	}
}

func (d *Daemon) independentSupervisor(name string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, p := range d.programs {
		if !p.External {
			continue
		}
		for _, role := range p.Roles {
			if id, ok := strings.CutPrefix(role, "supervisor:"); ok && (name == p.Name || name == id) {
				return true
			}
		}
	}
	return false
}
