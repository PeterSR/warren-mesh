package daemon

import (
	"encoding/json"
	"errors"
	"strings"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/internal/store"
)

// Every Status this node publishes belongs to the owner of its name prefix,
// which says from the store which names should exist; the engine's sweep
// retires the rest (receive/status_owners.go). The engine owns `node`,
// `rollout` and `refused`; the daemon owns `program`, `distribution` and `x`.
func (d *Daemon) registerStatusOwners() {
	e := d.node.Engine()
	e.SetShrunkNote(func(name string, was int) {
		d.log.Warn("status shrunk to be signed", "name", name, "bytes", was, "limit", object.StatusBodyBudget)
	})
	e.SetStatusOwner("program", receive.StatusOwnerFunc(d.wantedProgramStatus))
	e.SetStatusOwner("distribution", receive.StatusOwnerFunc(d.wantedDistStatus))
	e.SetStatusOwner("x", receive.StatusOwnerFunc(d.wantedOwnProgramStatus))
}

// sweepStatus retires this node's Statuses that no owner wants, and forgets
// that they were published, so one that is wanted again is published again.
func (d *Daemon) sweepStatus() {
	// The Secrets Programs made go in the same pass: they follow the same
	// set of Programs.
	defer d.sweepLocalSecrets()
	retired, err := d.node.Engine().SweepStatus()
	if err != nil {
		d.log.Debug("retire status", "err", err)
	}
	if len(retired) == 0 {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, name := range retired {
		delete(d.pub, name)
		if name == "node.summary" {
			d.summary = ""
		}
	}
}

// programSet answers whether the node has a Program or an ExternalProgram
// of a name, committed or staged, for the program-bound owners.
type programSet struct {
	d      *Daemon
	staged map[string]bool
	known  map[string]bool
}

func (d *Daemon) programSet() (*programSet, error) {
	staged, err := d.staged()
	if err != nil {
		return nil, err
	}
	ps := &programSet{d: d, staged: map[string]bool{}, known: map[string]bool{}}
	for _, o := range staged {
		if o.Kind == object.KindProgram || o.Kind == object.KindExternalProgram {
			ps.staged[o.Metadata.Name] = true
		}
	}
	return ps, nil
}

// has reports whether the node has a Program or an ExternalProgram of that
// name, committed or staged.
func (ps *programSet) has(name string) (bool, error) {
	if ps.staged[name] {
		return true, nil
	}
	if have, ok := ps.known[name]; ok {
		return have, nil
	}
	have := false
	for _, kind := range []string{object.KindProgram, object.KindExternalProgram} {
		_, err := ps.d.committed(kind, name)
		if err == nil {
			have = true
			break
		}
		if !errors.Is(err, store.ErrNotFound) {
			return false, err
		}
	}
	ps.known[name] = have
	return have, nil
}

// wantedProgramStatus wants `program.<name>` while the node has a Program or
// an ExternalProgram of that name, committed or staged: the programs
// publish reports on.
func (d *Daemon) wantedProgramStatus(names []string) (map[string]bool, error) {
	ps, err := d.programSet()
	if err != nil {
		return nil, err
	}
	out := map[string]bool{}
	for _, name := range names {
		sn, err := object.ParseStatusName(name)
		if err != nil || sn.UID != "" {
			continue
		}
		have, err := ps.has(sn.Name)
		if err != nil {
			return nil, err
		}
		if have {
			out[name] = true
		}
	}
	return out, nil
}

// wantedOwnProgramStatus wants a program's own Status (`x.<program>...`,
// written through the store API) while the node has a Program or an
// ExternalProgram of that name, committed or staged. A staged Program runs
// and writes its Status even while its commit is being refused, so staged
// counts as much as committed.
func (d *Daemon) wantedOwnProgramStatus(names []string) (map[string]bool, error) {
	ps, err := d.programSet()
	if err != nil {
		return nil, err
	}
	out := map[string]bool{}
	for _, name := range names {
		sn, err := object.ParseStatusName(name)
		if err != nil || sn.Prefix != "x" {
			continue
		}
		have, err := ps.has(sn.Program)
		if err != nil {
			return nil, err
		}
		out[name] = have
	}
	return out, nil
}

// wantedDistStatus wants `distribution.<name>.<uid>` while the last round
// reported on its uid, or while the uid is the live Distribution of a
// creator the node accepts (a `removed` or `unmatched` it reported earlier),
// or the deleted one whose removal it reported (`removed`, `orphaned`).
// Distributions that are gone or were replaced by a new uid, and those of
// creators the node does not accept, are not wanted. Before the first
// round it cannot tell.
func (d *Daemon) wantedDistStatus(names []string) (map[string]bool, error) {
	d.dists.mu.Lock()
	reported := d.dists.reported
	d.dists.mu.Unlock()
	if reported == nil {
		return nil, receive.ErrStatusNotReady
	}
	keep, err := d.node.Engine().DistributionStatusUIDs()
	if err != nil {
		return nil, err
	}
	self := d.node.Self()
	out := map[string]bool{}
	for _, name := range names {
		uid := name[strings.LastIndexByte(name, '.')+1:]
		live, ok := keep[uid]
		switch {
		case reported[uid] || live:
			out[name] = true
		case ok:
			id := object.Identity{Kind: object.KindStatus, Scope: self, Name: name}
			_, v, err := d.node.Store().VersionBlob(id.Key(), self)
			if err != nil {
				return nil, err
			}
			var was object.StatusBody
			out[name] = json.Unmarshal(v.Object.Body, &was) == nil && (was.State == receive.DistRemoved || was.State == receive.DistOrphaned)
		}
	}
	return out, nil
}
